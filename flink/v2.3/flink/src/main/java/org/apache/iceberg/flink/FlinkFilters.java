/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.NestedFieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.NaNUtil;

public class FlinkFilters {
  private FlinkFilters() {}

  private static final Pattern STARTS_WITH_PATTERN = Pattern.compile("([^%]+)%");

  private static final Map<FunctionDefinition, Operation> FILTERS =
      ImmutableMap.<FunctionDefinition, Operation>builder()
          .put(BuiltInFunctionDefinitions.EQUALS, Operation.EQ)
          .put(BuiltInFunctionDefinitions.NOT_EQUALS, Operation.NOT_EQ)
          .put(BuiltInFunctionDefinitions.GREATER_THAN, Operation.GT)
          .put(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, Operation.GT_EQ)
          .put(BuiltInFunctionDefinitions.LESS_THAN, Operation.LT)
          .put(BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, Operation.LT_EQ)
          .put(BuiltInFunctionDefinitions.IS_NULL, Operation.IS_NULL)
          .put(BuiltInFunctionDefinitions.IS_NOT_NULL, Operation.NOT_NULL)
          .put(BuiltInFunctionDefinitions.AND, Operation.AND)
          .put(BuiltInFunctionDefinitions.OR, Operation.OR)
          .put(BuiltInFunctionDefinitions.NOT, Operation.NOT)
          .put(BuiltInFunctionDefinitions.LIKE, Operation.STARTS_WITH)
          .buildOrThrow();

  /**
   * Convert flink expression to iceberg expression.
   *
   * <p>the BETWEEN, NOT_BETWEEN, IN expression will be converted by flink automatically. the
   * BETWEEN will be converted to (GT_EQ AND LT_EQ), the NOT_BETWEEN will be converted to (LT_EQ OR
   * GT_EQ), the IN will be converted to OR, so we do not add the conversion here
   *
   * @param flinkExpression the flink expression
   * @return the iceberg expression
   */
  public static Optional<Expression> convert(
      org.apache.flink.table.expressions.Expression flinkExpression) {
    return convert(flinkExpression, true);
  }

  private static Optional<Expression> convert(
      org.apache.flink.table.expressions.Expression flinkExpression, boolean nestedLikeAllowed) {
    if (!(flinkExpression instanceof CallExpression)) {
      return Optional.empty();
    }

    CallExpression call = (CallExpression) flinkExpression;
    Operation op = FILTERS.get(call.getFunctionDefinition());
    if (op != null) {
      switch (op) {
        case IS_NULL:
          return onlyChildAs(call, FieldReferenceExpression.class)
              .map(FieldReferenceExpression::getName)
              .map(Expressions::isNull);

        case NOT_NULL:
          return onlyChildAs(call, FieldReferenceExpression.class)
              .map(FieldReferenceExpression::getName)
              .map(Expressions::notNull);

        case LT:
          return convertFieldAndLiteral(Expressions::lessThan, Expressions::greaterThan, call);

        case LT_EQ:
          return convertFieldAndLiteral(
              Expressions::lessThanOrEqual, Expressions::greaterThanOrEqual, call);

        case GT:
          return convertFieldAndLiteral(Expressions::greaterThan, Expressions::lessThan, call);

        case GT_EQ:
          return convertFieldAndLiteral(
              Expressions::greaterThanOrEqual, Expressions::lessThanOrEqual, call);

        case EQ:
          return convertFieldAndLiteral(
              (ref, lit) -> {
                if (NaNUtil.isNaN(lit)) {
                  return Expressions.isNaN(ref);
                } else {
                  return Expressions.equal(ref, lit);
                }
              },
              call);

        case NOT_EQ:
          return convertFieldAndLiteral(
              (ref, lit) -> {
                if (NaNUtil.isNaN(lit)) {
                  return Expressions.notNaN(ref);
                } else {
                  return Expressions.notEqual(ref, lit);
                }
              },
              call);

        case NOT:
          return onlyChildAs(call, CallExpression.class)
              .flatMap(child -> convert(child, false))
              .map(Expressions::not);

        case AND:
          return convertLogicExpression(Expressions::and, call, nestedLikeAllowed);

        case OR:
          return convertLogicExpression(Expressions::or, call, false);

        case STARTS_WITH:
          return convertLike(call, nestedLikeAllowed);
      }
    }

    return Optional.empty();
  }

  private static <T extends ResolvedExpression> Optional<T> onlyChildAs(
      CallExpression call, Class<T> expectedChildClass) {
    List<ResolvedExpression> children = call.getResolvedChildren();
    if (children.size() != 1) {
      return Optional.empty();
    }

    ResolvedExpression child = children.get(0);
    if (!expectedChildClass.isInstance(child)) {
      return Optional.empty();
    }

    return Optional.of(expectedChildClass.cast(child));
  }

  private static Optional<Expression> convertLike(CallExpression call, boolean nestedLikeAllowed) {
    List<ResolvedExpression> args = call.getResolvedChildren();
    if (args.size() != 2) {
      return Optional.empty();
    }

    ResolvedExpression left = args.get(0);
    ResolvedExpression right = args.get(1);
    Optional<String> name = fieldName(left);
    boolean nested = left instanceof NestedFieldReferenceExpression;

    if (name.isPresent() && right instanceof ValueLiteralExpression) {
      return convertLiteral((ValueLiteralExpression) right)
          .flatMap(
              lit -> {
                if (lit instanceof String) {
                  String pattern = (String) lit;
                  Matcher matcher = STARTS_WITH_PATTERN.matcher(pattern);
                  // exclude special char of LIKE
                  // '_' is the wildcard of the SQL LIKE
                  // nested LIKE is kept out of NOT and OR (#18412) and out of prefixes whose
                  // UTF-16 length differs from their code point count (#18922)
                  if (!pattern.contains("_")
                      && matcher.matches()
                      && (!nested || (nestedLikeAllowed && isBmpOnly(matcher.group(1))))) {
                    return Optional.of(Expressions.startsWith(name.get(), matcher.group(1)));
                  }
                }

                return Optional.empty();
              });
    }

    return Optional.empty();
  }

  private static Optional<Expression> convertLogicExpression(
      BiFunction<Expression, Expression, Expression> function,
      CallExpression call,
      boolean nestedLikeAllowed) {
    List<ResolvedExpression> args = call.getResolvedChildren();
    if (args == null || args.size() != 2) {
      return Optional.empty();
    }

    Optional<Expression> left = convert(args.get(0), nestedLikeAllowed);
    Optional<Expression> right = convert(args.get(1), nestedLikeAllowed);
    if (left.isPresent() && right.isPresent()) {
      return Optional.of(function.apply(left.get(), right.get()));
    }

    return Optional.empty();
  }

  private static Optional<Object> convertLiteral(ValueLiteralExpression expression) {
    Optional<?> value =
        expression.getValueAs(
            expression.getOutputDataType().getLogicalType().getDefaultConversion());
    return value.map(
        o -> {
          if (o instanceof LocalDateTime) {
            return DateTimeUtil.microsFromTimestamp((LocalDateTime) o);
          } else if (o instanceof Instant) {
            return DateTimeUtil.microsFromInstant((Instant) o);
          } else if (o instanceof LocalTime) {
            return DateTimeUtil.microsFromTime((LocalTime) o);
          } else if (o instanceof LocalDate) {
            return DateTimeUtil.daysFromDate((LocalDate) o);
          }

          return o;
        });
  }

  private static Optional<Expression> convertFieldAndLiteral(
      BiFunction<String, Object, Expression> expr, CallExpression call) {
    return convertFieldAndLiteral(expr, expr, call);
  }

  private static Optional<Expression> convertFieldAndLiteral(
      BiFunction<String, Object, Expression> convertLR,
      BiFunction<String, Object, Expression> convertRL,
      CallExpression call) {
    List<ResolvedExpression> args = call.getResolvedChildren();
    if (args.size() != 2) {
      return Optional.empty();
    }

    ResolvedExpression left = args.get(0);
    ResolvedExpression right = args.get(1);
    Optional<String> leftName = fieldName(left);
    Optional<String> rightName = fieldName(right);
    Operation op = FILTERS.get(call.getFunctionDefinition());

    if (leftName.isPresent()
        && right instanceof ValueLiteralExpression
        && nestedComparisonSupported(op, left, (ValueLiteralExpression) right)) {
      Optional<Object> lit = convertLiteral((ValueLiteralExpression) right);
      if (lit.isPresent()) {
        return Optional.of(convertLR.apply(leftName.get(), lit.get()));
      }
    } else if (left instanceof ValueLiteralExpression
        && rightName.isPresent()
        && nestedComparisonSupported(op, right, (ValueLiteralExpression) left)) {
      Optional<Object> lit = convertLiteral((ValueLiteralExpression) left);
      if (lit.isPresent()) {
        return Optional.of(convertRL.apply(rightName.get(), lit.get()));
      }
    }

    return Optional.empty();
  }

  private static boolean nestedComparisonSupported(
      Operation op, ResolvedExpression field, ValueLiteralExpression literal) {
    if (!(field instanceof NestedFieldReferenceExpression)) {
      return true;
    }

    LogicalType literalType = literal.getOutputDataType().getLogicalType();
    return switch (field.getOutputDataType().getLogicalType().getTypeRoot()) {
      case VARCHAR ->
          (op == Operation.EQ || op == Operation.NOT_EQ)
              && literalType.is(LogicalTypeFamily.CHARACTER_STRING);
      case INTEGER, BIGINT ->
          literalType.is(LogicalTypeRoot.INTEGER) || literalType.is(LogicalTypeRoot.BIGINT);
      default -> false;
    };
  }

  private static boolean isBmpOnly(String value) {
    return value.codePointCount(0, value.length()) == value.length();
  }

  private static Optional<String> fieldName(ResolvedExpression expression) {
    if (expression instanceof FieldReferenceExpression) {
      return Optional.of(((FieldReferenceExpression) expression).getName());
    } else if (expression instanceof NestedFieldReferenceExpression) {
      String[] fieldNames = ((NestedFieldReferenceExpression) expression).getFieldNames();
      return Optional.of(String.join(".", fieldNames));
    }

    return Optional.empty();
  }
}
