package uk.ac.ebi.grebi;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * The matrix of a list of result rows, computed here rather than in SQL: for
 * a template that has no materialised table, over the rows of a live run.
 * The rows are as the query endpoint returns them unresolved, a node being
 * an object with its grebi:nodeId and grebi:name. The result is the one the
 * pivot of a materialised table gives for the same rows.
 */
public final class MatrixPivot {

    private MatrixPivot() {}

    /** What one cell has gathered from the rows behind it. */
    private static final class Gathered {
        long count;
        Set<String> distinct;
        double sum;
        boolean summed;
    }

    /** A value of an axis column: what identifies it and what to show for it. */
    private record AxisValue(String key, String name) {}

    /**
     * @param columnType the type of a result column by its id
     * @param graph      the graph, whose name a live run puts before each node id
     */
    public static Matrix pivot(MatrixRequest request, Function<String, String> columnType, String graph,
            Iterable<Map<String, Object>> rows) {

        String rowType = columnType.apply(request.rows);
        String columnsType = columnType.apply(request.columns);
        String cellType = request.cellColumn == null ? null : columnType.apply(request.cellColumn);

        // row key -> column key -> what the cell gathered; the least name seen for each key
        Map<String, Map<String, Gathered>> gathered = new HashMap<>();
        Map<String, String> rowNames = new HashMap<>();
        Map<String, String> columnNames = new HashMap<>();

        for (var row : rows) {
            var rowValues = axisValues(row.get(request.rows), rowType, graph);
            var columnValues = axisValues(row.get(request.columns), columnsType, graph);
            if (rowValues.isEmpty() || columnValues.isEmpty()) {
                continue;
            }
            Object cellValue = request.cellColumn == null ? null : row.get(request.cellColumn);
            for (var r : rowValues) {
                rowNames.merge(r.key(), r.name(), MatrixPivot::lesser);
                for (var c : columnValues) {
                    columnNames.merge(c.key(), c.name(), MatrixPivot::lesser);
                    var cell = gathered.computeIfAbsent(r.key(), k -> new HashMap<>())
                            .computeIfAbsent(c.key(), k -> new Gathered());
                    cell.count++;
                    if (request.cellKind == MatrixRequest.CellKind.DISTINCT) {
                        String distinct = MatrixRequest.isNode(cellType) ? nodeId(cellValue, graph) : text(cellValue);
                        if (distinct != null) {
                            if (cell.distinct == null) {
                                cell.distinct = new HashSet<>();
                            }
                            cell.distinct.add(distinct);
                        }
                    } else if (request.cellKind == MatrixRequest.CellKind.SUM) {
                        Double number = number(cellValue);
                        if (number != null) {
                            cell.sum += number;
                            cell.summed = true;
                        }
                    }
                }
            }
        }

        // the cells that have a value, and the total of each row and column
        Map<String, Map<String, Double>> values = new HashMap<>();
        Map<String, Double> rowTotals = new HashMap<>();
        Map<String, Double> columnTotals = new HashMap<>();
        for (var r : gathered.entrySet()) {
            for (var c : r.getValue().entrySet()) {
                Double value = value(request.cellKind, c.getValue());
                if (value == null) {
                    continue;
                }
                values.computeIfAbsent(r.getKey(), k -> new HashMap<>()).put(c.getKey(), value);
                rowTotals.merge(r.getKey(), value, Double::sum);
                columnTotals.merge(c.getKey(), value, Double::sum);
            }
        }

        boolean integral = request.cellKind != MatrixRequest.CellKind.SUM || MatrixRequest.isInteger(cellType);
        Matrix matrix = new Matrix(request.cellsKind());
        var rowKeys = headers(rowTotals, rowNames, request.maxRows, integral, matrix.rows);
        var columnKeys = headers(columnTotals, columnNames, request.maxColumns, integral, matrix.columns);
        matrix.omitted.put("rows", (long) rowTotals.size() - rowKeys.size());
        matrix.omitted.put("columns", (long) columnTotals.size() - columnKeys.size());
        for (int r = 0; r < rowKeys.size(); r++) {
            var ofRow = values.get(rowKeys.get(r));
            for (int c = 0; c < columnKeys.size(); c++) {
                Double value = ofRow.get(columnKeys.get(c));
                if (value != null) {
                    matrix.cells.add(new Matrix.Cell(r, c, Matrix.number(value, integral)));
                }
            }
        }
        return matrix;
    }

    /**
     * The headers of an axis, greatest total first, then by name and by key so
     * that the order never depends on how the rows came; the first `max` of
     * them are added to `out` and their keys returned.
     */
    private static List<String> headers(Map<String, Double> totals, Map<String, String> names, int max,
            boolean integral, List<Matrix.Header> out) {
        List<String> keys = new ArrayList<>(totals.keySet());
        keys.sort(Comparator.<String, Double>comparing(totals::get).reversed()
                .thenComparing(names::get)
                .thenComparing(Comparator.naturalOrder()));
        if (keys.size() > max) {
            keys = new ArrayList<>(keys.subList(0, max));
        }
        for (String key : keys) {
            out.add(new Matrix.Header(key, names.get(key), Matrix.number(totals.get(key), integral)));
        }
        return keys;
    }

    /** The value of a cell, null when the rows behind it gave it none. */
    private static Double value(MatrixRequest.CellKind kind, Gathered cell) {
        return switch (kind) {
            case COUNT -> (double) cell.count;
            case DISTINCT -> cell.distinct == null ? null : (double) cell.distinct.size();
            case SUM -> cell.summed ? cell.sum : null;
        };
    }

    private static String lesser(String a, String b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    /** The values a row has in an axis column: one, or each member of a list, or none. */
    private static List<AxisValue> axisValues(Object value, String type, String graph) {
        if (value == null) {
            return List.of();
        }
        if (MatrixRequest.isNode(type)) {
            String id = nodeId(value, graph);
            if (id == null) {
                return List.of();
            }
            String name = nodeName(value);
            return List.of(new AxisValue(id, name == null ? id : name));
        }
        if (MatrixRequest.isList(type)) {
            // each member, as unnest gives them for a stored row
            List<AxisValue> out = new ArrayList<>();
            Collection<?> members = value instanceof Collection<?> c ? c : List.of(value);
            for (Object member : members) {
                if (member != null) {
                    out.add(new AxisValue(member.toString(), member.toString()));
                }
            }
            return out;
        }
        String text = text(value);
        return text == null ? List.of() : List.of(new AxisValue(text, text));
    }

    /** A node value's id, without the graph a live run puts before it. */
    private static String nodeId(Object value, String graph) {
        if (!(value instanceof Map<?, ?> node) || !(node.get("grebi:nodeId") instanceof String id)) {
            return null;
        }
        String prefix = graph + ":";
        return id.startsWith(prefix) ? id.substring(prefix.length()) : id;
    }

    /** A node value's name: the first of its grebi:name. */
    private static String nodeName(Object value) {
        Object names = ((Map<?, ?>) value).get("grebi:name");
        if (names instanceof Collection<?> c) {
            for (Object name : c) {
                if (name != null) {
                    return name.toString();
                }
            }
            return null;
        }
        return names == null ? null : names.toString();
    }

    private static String text(Object value) {
        if (value instanceof Collection<?> c) {
            // a list-valued property that came through without [0] in the Cypher
            return c.isEmpty() ? null : text(c.iterator().next());
        }
        return value == null ? null : value.toString();
    }

    /** A value to sum: a number, NaN and the infinities left out as they are from a sum in SQL. */
    private static Double number(Object value) {
        Double number = null;
        if (value instanceof Number n) {
            number = n.doubleValue();
        } else if (value instanceof String s && !s.isBlank()) {
            try {
                number = Double.parseDouble(s);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return number != null && Double.isFinite(number) ? number : null;
    }
}
