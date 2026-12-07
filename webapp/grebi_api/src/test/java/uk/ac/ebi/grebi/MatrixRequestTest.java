package uk.ac.ebi.grebi;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** What a matrix request may ask for, and what it is told when it asks for something else. */
class MatrixRequestTest {

    static final Map<String, String> TYPES = Map.of(
            "trait", "GraphNodeId",
            "exposure", "GraphNodeId",
            "study", "GraphNodeId",
            "resource", "string",
            "ds", "DatasourceList",
            "score", "float",
            "n", "int",
            "edge_id", "EdgeId");

    static MatrixRequest parse(String... keysAndValues) {
        var query = new LinkedHashMap<String, List<String>>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            query.merge(keysAndValues[i], List.of(keysAndValues[i + 1]),
                    (a, b) -> java.util.stream.Stream.concat(a.stream(), b.stream()).toList());
        }
        return MatrixRequest.parse(query, TYPES::get);
    }

    static String refused(String... keysAndValues) {
        return assertThrows(IllegalArgumentException.class, () -> parse(keysAndValues)).getMessage();
    }

    @Test
    void theAxesAreTwoColumnsAndACellCountsRowsByDefault() {
        var request = parse("rows", "exposure", "columns", "trait");
        assertEquals("exposure", request.rows);
        assertEquals("trait", request.columns);
        assertEquals(MatrixRequest.CellKind.COUNT, request.cellKind);
        assertNull(request.cellColumn);
        assertEquals("count", request.cellsKind());
        assertEquals(50, request.maxRows);
        assertEquals(30, request.maxColumns);
        // the parameters of the template and its narrowing are not the matrix's to judge
        assertEquals("count", parse("rows", "exposure", "columns", "ds", "cells", "count", "trait_id", "mondo:1", "trait", "x").cellsKind());
    }

    @Test
    void aCellCanCountTheDistinctValuesOfANodeOrStringColumnOrSumANumber() {
        var distinct = parse("rows", "exposure", "columns", "resource", "cells", "distinct:study");
        assertEquals(MatrixRequest.CellKind.DISTINCT, distinct.cellKind);
        assertEquals("study", distinct.cellColumn);
        assertEquals("distinct:study", distinct.cellsKind());
        assertEquals("distinct:resource", parse("rows", "exposure", "columns", "trait", "cells", "distinct:resource").cellsKind());

        var sum = parse("rows", "exposure", "columns", "ds", "cells", "sum:score");
        assertEquals(MatrixRequest.CellKind.SUM, sum.cellKind);
        assertEquals("sum:score", sum.cellsKind());
        assertEquals("sum:n", parse("rows", "exposure", "columns", "ds", "cells", "sum:n").cellsKind());
    }

    @Test
    void theLimitsHaveDefaultsAndCaps() {
        var request = parse("rows", "exposure", "columns", "trait", "maxRows", "200", "maxColumns", "1");
        assertEquals(200, request.maxRows);
        assertEquals(1, request.maxColumns);
        assertEquals("maxRows must be between 1 and 200", refused("rows", "exposure", "columns", "trait", "maxRows", "201"));
        assertEquals("maxRows must be between 1 and 200", refused("rows", "exposure", "columns", "trait", "maxRows", "0"));
        assertEquals("maxColumns must be between 1 and 100", refused("rows", "exposure", "columns", "trait", "maxColumns", "101"));
        assertEquals("maxColumns must be an integer", refused("rows", "exposure", "columns", "trait", "maxColumns", "many"));
    }

    @Test
    void bothAxesAreRequiredOnceAndDifferent() {
        assertEquals("rows is required: the result column whose values are the rows of the matrix", refused("columns", "trait"));
        assertEquals("columns is required: the result column whose values are the columns of the matrix", refused("rows", "trait"));
        assertEquals("columns is required: the result column whose values are the columns of the matrix",
                refused("rows", "trait", "columns", " "));
        assertEquals("rows may be given only once", refused("rows", "trait", "rows", "exposure", "columns", "ds"));
        assertEquals("rows and columns must be two different columns", refused("rows", "trait", "columns", "trait"));
    }

    @Test
    void anAxisIsAColumnOfTheQueryWhoseValuesCanSpanIt() {
        assertEquals("rows: the query has no result column nope", refused("rows", "nope", "columns", "trait"));
        assertEquals("columns: an axis is a GraphNodeId, string or DatasourceList column; score is of type float",
                refused("rows", "trait", "columns", "score"));
        assertEquals("rows: an axis is a GraphNodeId, string or DatasourceList column; edge_id is of type EdgeId",
                refused("rows", "edge_id", "columns", "trait"));
    }

    @Test
    void theCellFunctionMustSuitItsColumn() {
        assertEquals("cells must be count, distinct:<column> or sum:<column>", refused("rows", "trait", "columns", "ds", "cells", "mean:score"));
        assertEquals("cells must be count, distinct:<column> or sum:<column>", refused("rows", "trait", "columns", "ds", "cells", "study"));
        assertEquals("cells: the query has no result column nope", refused("rows", "trait", "columns", "ds", "cells", "distinct:nope"));
        assertEquals("cells: the query has no result column ", refused("rows", "trait", "columns", "ds", "cells", "sum:"));
        assertEquals("cells: sum adds up an int or float column; study is of type GraphNodeId",
                refused("rows", "trait", "columns", "ds", "cells", "sum:study"));
        assertEquals("cells: distinct counts the values of a GraphNodeId or string column; score is of type float",
                refused("rows", "trait", "columns", "ds", "cells", "distinct:score"));
        assertEquals("cells may be given only once", refused("rows", "trait", "columns", "ds", "cells", "count", "cells", "count"));
    }
}
