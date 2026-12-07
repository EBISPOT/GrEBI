package uk.ac.ebi.grebi;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * What a matrix request asks for: the two result columns spanning the axes,
 * what a cell holds, and how many values of each axis to keep. Read from the
 * query string and checked against the column types of the template, so that
 * everything wrong with a request is said before any query runs.
 */
public final class MatrixRequest {

    public static final int DEFAULT_MAX_ROWS = 50;
    public static final int MAX_MAX_ROWS = 200;
    public static final int DEFAULT_MAX_COLUMNS = 30;
    public static final int MAX_MAX_COLUMNS = 100;

    /** The query parameters that are the matrix's own, neither template parameters nor narrowing. */
    public static final Set<String> KEYS = Set.of("rows", "columns", "cells", "maxRows", "maxColumns");

    public enum CellKind {
        /** the rows behind the cell */
        COUNT,
        /** the distinct values of a column among them */
        DISTINCT,
        /** the sum of a numeric column over them */
        SUM
    }

    public final String rows;
    public final String columns;
    public final CellKind cellKind;
    /** The column counted or summed; null for COUNT. */
    public final String cellColumn;
    public final int maxRows;
    public final int maxColumns;

    private MatrixRequest(String rows, String columns, CellKind cellKind, String cellColumn, int maxRows, int maxColumns) {
        this.rows = rows;
        this.columns = columns;
        this.cellKind = cellKind;
        this.cellColumn = cellColumn;
        this.maxRows = maxRows;
        this.maxColumns = maxColumns;
    }

    /** `cells` in its canonical form: count, distinct:&lt;column&gt; or sum:&lt;column&gt;. */
    public String cellsKind() {
        return switch (cellKind) {
            case COUNT -> "count";
            case DISTINCT -> "distinct:" + cellColumn;
            case SUM -> "sum:" + cellColumn;
        };
    }

    public static boolean isNode(String columnType) {
        return "GraphNodeId".equals(columnType);
    }

    public static boolean isString(String columnType) {
        return "string".equalsIgnoreCase(columnType);
    }

    public static boolean isList(String columnType) {
        return "DatasourceList".equals(columnType);
    }

    public static boolean isInteger(String columnType) {
        return "int".equals(columnType) || "integer".equals(columnType);
    }

    public static boolean isNumber(String columnType) {
        return isInteger(columnType) || "float".equals(columnType);
    }

    /** A column whose values can span an axis. */
    public static boolean isAxis(String columnType) {
        return isNode(columnType) || isString(columnType) || isList(columnType);
    }

    /**
     * @param columnType the type of a result column by its id, null for an id that names none
     * @throws IllegalArgumentException saying what is wrong with the request
     */
    public static MatrixRequest parse(Map<String, List<String>> queryParams, Function<String, String> columnType) {
        String rows = axis("rows", queryParams, columnType);
        String columns = axis("columns", queryParams, columnType);
        if (rows.equals(columns)) {
            throw new IllegalArgumentException("rows and columns must be two different columns");
        }

        CellKind cellKind = CellKind.COUNT;
        String cellColumn = null;
        String cells = single("cells", queryParams);
        if (cells != null && !cells.equals("count")) {
            int colon = cells.indexOf(':');
            String function = colon < 0 ? "" : cells.substring(0, colon);
            cellColumn = colon < 0 ? "" : cells.substring(colon + 1);
            if (function.equals("distinct")) {
                cellKind = CellKind.DISTINCT;
            } else if (function.equals("sum")) {
                cellKind = CellKind.SUM;
            } else {
                throw new IllegalArgumentException("cells must be count, distinct:<column> or sum:<column>");
            }
            String type = knownColumn("cells", cellColumn, columnType);
            if (cellKind == CellKind.DISTINCT && !(isNode(type) || isString(type))) {
                throw new IllegalArgumentException("cells: distinct counts the values of a GraphNodeId or string column; "
                        + cellColumn + " is " + describe(type));
            }
            if (cellKind == CellKind.SUM && !isNumber(type)) {
                throw new IllegalArgumentException("cells: sum adds up an int or float column; "
                        + cellColumn + " is " + describe(type));
            }
        }

        return new MatrixRequest(rows, columns, cellKind, cellColumn,
                limit("maxRows", queryParams, DEFAULT_MAX_ROWS, MAX_MAX_ROWS),
                limit("maxColumns", queryParams, DEFAULT_MAX_COLUMNS, MAX_MAX_COLUMNS));
    }

    private static String axis(String name, Map<String, List<String>> queryParams, Function<String, String> columnType) {
        String column = single(name, queryParams);
        if (column == null) {
            throw new IllegalArgumentException(name + " is required: the result column whose values are the "
                    + name + " of the matrix");
        }
        String type = knownColumn(name, column, columnType);
        if (!isAxis(type)) {
            throw new IllegalArgumentException(name + ": an axis is a GraphNodeId, string or DatasourceList column; "
                    + column + " is " + describe(type));
        }
        return column;
    }

    private static String knownColumn(String name, String column, Function<String, String> columnType) {
        String type = column.isEmpty() ? null : columnType.apply(column);
        if (type == null) {
            throw new IllegalArgumentException(name + ": the query has no result column " + column);
        }
        return type;
    }

    private static String describe(String columnType) {
        return columnType.isEmpty() ? "untyped" : "of type " + columnType;
    }

    /** The one value of a parameter, null when it is absent or blank. */
    private static String single(String name, Map<String, List<String>> queryParams) {
        List<String> values = queryParams.get(name);
        if (values == null || values.isEmpty()) {
            return null;
        }
        if (values.size() > 1) {
            throw new IllegalArgumentException(name + " may be given only once");
        }
        String value = values.get(0);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static int limit(String name, Map<String, List<String>> queryParams, int byDefault, int most) {
        String value = single(name, queryParams);
        if (value == null) {
            return byDefault;
        }
        int n;
        try {
            n = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer");
        }
        if (n < 1 || n > most) {
            throw new IllegalArgumentException(name + " must be between 1 and " + most);
        }
        return n;
    }
}
