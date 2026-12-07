package uk.ac.ebi.grebi;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A pivot of a query template's rows over two of its result columns, as
 * /query/{templateId}/matrix serves it: the headers of each axis ordered by
 * their totals, and the cells that have a value. The fields are the JSON.
 */
public final class Matrix {

    /** One value of an axis column. */
    public static final class Header {
        /** The node id of a node column's value; otherwise the value itself. */
        public final String key;
        /** What to show: the node's name, or the value. */
        public final String name;
        /** The sum of this header's cells over the whole other axis, the part left out included. */
        public final Number total;

        public Header(String key, String name, Number total) {
            this.key = key;
            this.name = name;
            this.total = total;
        }
    }

    /** A cell that has a value, by the positions of its row and column in the headers. */
    public static final class Cell {
        public final int row;
        public final int column;
        public final Number value;

        public Cell(int row, int column, Number value) {
            this.row = row;
            this.column = column;
            this.value = value;
        }
    }

    public final List<Header> rows = new ArrayList<>();
    public final List<Header> columns = new ArrayList<>();
    /** Sparse, ordered by row and then column. */
    public final List<Cell> cells = new ArrayList<>();
    /** How many values of each axis were left out by maxRows and maxColumns. */
    public final Map<String, Long> omitted = new LinkedHashMap<>();
    /** What a cell holds, as the request's `cells` said it. */
    public final String cells_kind;
    /** The value counts of the facet columns over the rows the matrix was made from. */
    public Map<String, Map<String, Long>> facetFieldToCounts = new LinkedHashMap<>();
    /**
     * Only for a template without a materialised table, whose matrix is made
     * from the rows of a live run: whether the run had more rows than were read.
     */
    public Boolean truncated;

    /** A count or a sum as the JSON has it: whole, unless it is a sum of floats. */
    public static Number number(double value, boolean integral) {
        return integral ? (Number) Math.round(value) : (Number) value;
    }

    public Matrix(String cellsKind) {
        this.cells_kind = cellsKind;
        omitted.put("rows", 0L);
        omitted.put("columns", 0L);
    }
}
