package uk.ac.ebi.grebi;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The matrix of a list of rows, as a template without a materialised table gets it. */
class MatrixPivotTest {

    static final Map<String, String> TYPES = Map.of(
            "trait", "GraphNodeId", "exposure", "GraphNodeId", "study", "GraphNodeId",
            "resource", "string", "ds", "DatasourceList", "score", "float", "n", "int");

    /** A node as a live run returns it: the graph before its id, its names in a list. */
    static Map<String, Object> node(String id, String name) {
        return Map.of("grebi:nodeId", "g1:" + id, "grebi:name", List.of(name));
    }

    static Map<String, Object> row(String exposure, String trait, String study, String resource, List<String> ds, Double score, Integer n) {
        var row = new LinkedHashMap<String, Object>();
        row.put("exposure", exposure == null ? null : node("ecto:" + exposure, exposure));
        row.put("trait", trait == null ? null : node("mondo:" + trait, trait));
        row.put("study", study == null ? null : node(study, "study " + study));
        row.put("resource", resource);
        row.put("ds", ds);
        row.put("score", score);
        row.put("n", n);
        return row;
    }

    // smoking: COPD from studies S1 (twice: annotated from its record and from its
    // publication) and S2, asthma from S1; lithium: bipolar from S3; one row
    // without a trait, which belongs to no cell
    static final List<Map<String, Object>> ROWS = List.of(
            row("smoking", "COPD", "S1", "GWAS Catalog", List.of("GWAS", "ai_anno"), 1.5, 2),
            row("smoking", "COPD", "S1", "GWAS Catalog", List.of("GWAS"), 2.0, 3),
            row("smoking", "COPD", "S2", "PRIDE", List.of("PRIDE", "ai_anno"), null, null),
            row("smoking", "asthma", "S1", "GWAS Catalog", List.of("GWAS"), 0.25, 1),
            row("lithium", "bipolar", "S3", "MetaboLights", List.of("MetaboLights"), 4.0, 10),
            row("lithium", null, "S4", "GWAS Catalog", List.of("GWAS"), 9.0, 9));

    static MatrixRequest request(String... keysAndValues) {
        var query = new LinkedHashMap<String, List<String>>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            query.put(keysAndValues[i], List.of(keysAndValues[i + 1]));
        }
        return MatrixRequest.parse(query, TYPES::get);
    }

    static Matrix pivot(List<Map<String, Object>> rows, String... keysAndValues) {
        return MatrixPivot.pivot(request(keysAndValues), TYPES::get, "g1", rows);
    }

    static List<String> headers(List<Matrix.Header> headers) {
        return headers.stream().map(h -> h.key + "|" + h.name + "|" + h.total).toList();
    }

    static List<String> cells(Matrix matrix) {
        return matrix.cells.stream().map(c -> matrix.rows.get(c.row).name + " x " + matrix.columns.get(c.column).name + " = " + c.value).toList();
    }

    @Test
    void countsTheRowsBehindEachCellAndOrdersTheAxesByTotal() {
        var matrix = pivot(ROWS, "rows", "exposure", "columns", "trait");
        // a node is keyed by its id without the graph, and named by its name
        assertEquals(List.of("ecto:smoking|smoking|4", "ecto:lithium|lithium|1"), headers(matrix.rows));
        assertEquals(List.of("mondo:COPD|COPD|3", "mondo:asthma|asthma|1", "mondo:bipolar|bipolar|1"), headers(matrix.columns),
                "equal totals are ordered by name");
        assertEquals(List.of("smoking x COPD = 3", "smoking x asthma = 1", "lithium x bipolar = 1"), cells(matrix));
        assertEquals(Map.of("rows", 0L, "columns", 0L), matrix.omitted);
        assertEquals("count", matrix.cells_kind);
    }

    @Test
    void distinctCountsANodeOnceHoweverManyRowsItHas() {
        var matrix = pivot(ROWS, "rows", "exposure", "columns", "trait", "cells", "distinct:study");
        assertEquals(List.of("smoking x COPD = 2", "smoking x asthma = 1", "lithium x bipolar = 1"), cells(matrix));
        assertEquals(List.of("ecto:smoking|smoking|3", "ecto:lithium|lithium|1"), headers(matrix.rows));
        assertEquals("distinct:study", matrix.cells_kind);

        var byResource = pivot(ROWS, "rows", "exposure", "columns", "resource", "cells", "distinct:study");
        // the row without a trait counts here: only its axes need a value
        assertEquals(List.of("lithium x GWAS Catalog = 1", "lithium x MetaboLights = 1", "smoking x GWAS Catalog = 1", "smoking x PRIDE = 1"),
                cells(byResource));
        assertEquals(List.of("GWAS Catalog|GWAS Catalog|2", "MetaboLights|MetaboLights|1", "PRIDE|PRIDE|1"), headers(byResource.columns));
    }

    @Test
    void aRowCountsUnderEachMemberOfAListColumn() {
        var matrix = pivot(ROWS, "rows", "exposure", "columns", "ds");
        assertEquals(List.of("GWAS|GWAS|4", "ai_anno|ai_anno|2", "MetaboLights|MetaboLights|1", "PRIDE|PRIDE|1"), headers(matrix.columns));
        assertEquals(List.of("smoking x GWAS = 3", "smoking x ai_anno = 2", "smoking x PRIDE = 1",
                "lithium x GWAS = 1", "lithium x MetaboLights = 1"), cells(matrix));
    }

    @Test
    void sumsAreWholeForAnIntColumnAndLeaveOutCellsWithoutAValue() {
        var floats = pivot(ROWS, "rows", "exposure", "columns", "trait", "cells", "sum:score");
        assertEquals(List.of("lithium x bipolar = 4.0", "smoking x COPD = 3.5", "smoking x asthma = 0.25"), cells(floats));
        assertEquals(List.of("ecto:lithium|lithium|4.0", "ecto:smoking|smoking|3.75"), headers(floats.rows));

        var ints = pivot(ROWS, "rows", "exposure", "columns", "resource", "cells", "sum:n");
        // smoking x PRIDE has one row and it has no n: no cell, and no PRIDE column
        assertEquals(List.of("lithium x GWAS Catalog = 9", "lithium x MetaboLights = 10", "smoking x GWAS Catalog = 6"), cells(ints));
        assertEquals(List.of("GWAS Catalog|GWAS Catalog|15", "MetaboLights|MetaboLights|10"), headers(ints.columns));
    }

    @Test
    void keepsTheGreatestTotalsAndSaysHowManyWereLeftOut() {
        var matrix = pivot(ROWS, "rows", "exposure", "columns", "trait", "maxRows", "1", "maxColumns", "2");
        assertEquals(List.of("ecto:smoking|smoking|4"), headers(matrix.rows));
        assertEquals(List.of("mondo:COPD|COPD|3", "mondo:asthma|asthma|1"), headers(matrix.columns));
        assertEquals(List.of("smoking x COPD = 3", "smoking x asthma = 1"), cells(matrix));
        assertEquals(Map.of("rows", 1L, "columns", 1L), matrix.omitted);
    }

    @Test
    void theOrderOfTheRowsDoesNotChangeTheMatrix() {
        var shuffled = new ArrayList<>(ROWS);
        Collections.reverse(shuffled);
        for (String cells : List.of("count", "distinct:study")) {
            var expected = pivot(ROWS, "rows", "exposure", "columns", "trait", "cells", cells);
            var actual = pivot(shuffled, "rows", "exposure", "columns", "trait", "cells", cells);
            assertEquals(headers(expected.rows), headers(actual.rows));
            assertEquals(headers(expected.columns), headers(actual.columns));
            assertEquals(cells(expected), cells(actual));
        }
    }

    @Test
    void twoNodesOfOneNameAreTwoHeadersAndANodeWithoutANameIsNamedByItsId() {
        List<Map<String, Object>> rows = List.of(
                Map.of("exposure", Map.of("grebi:nodeId", "g1:ecto:1", "grebi:name", List.of("lead")), "resource", "A"),
                Map.of("exposure", Map.of("grebi:nodeId", "g1:ecto:2", "grebi:name", List.of("lead")), "resource", "A"),
                Map.of("exposure", Map.of("grebi:nodeId", "ecto:3"), "resource", "A"));
        var matrix = pivot(rows, "rows", "exposure", "columns", "resource");
        assertEquals(List.of("ecto:3|ecto:3|1", "ecto:1|lead|1", "ecto:2|lead|1"), headers(matrix.rows));
    }

    /** Things of two kinds, one of them without a name, with weights that are not all numbers. */
    static final List<Map<String, Object>> THINGS = List.of(
            thing("n1", null, "a", 1.5),
            thing("n2", "named", "a", Double.NaN),
            thing("n2", "named", "b", 2.5),
            thing("n1", null, "b", Double.POSITIVE_INFINITY));

    static Map<String, Object> thing(String id, String name, String kind, Double weight) {
        var node = new LinkedHashMap<String, Object>();
        node.put("grebi:nodeId", "g1:" + id);
        if (name != null) {
            node.put("grebi:name", List.of(name));
        }
        var row = new LinkedHashMap<String, Object>();
        row.put("thing", node);
        row.put("kind", kind);
        row.put("weight", weight);
        return row;
    }

    static Matrix pivotThings(String... keysAndValues) {
        Map<String, String> types = Map.of("thing", "GraphNodeId", "kind", "string", "weight", "float");
        var query = new LinkedHashMap<String, List<String>>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            query.put(keysAndValues[i], List.of(keysAndValues[i + 1]));
        }
        return MatrixPivot.pivot(MatrixRequest.parse(query, types::get), types::get, "g1", THINGS);
    }

    @Test
    void aSumLeavesOutWhatIsNotANumber() {
        var matrix = pivotThings("rows", "thing", "columns", "kind", "cells", "sum:weight");
        // NaN and infinity are in a float column but not in JSON: the cells that hold nothing else have no value
        assertEquals(List.of("named x b = 2.5", "n1 x a = 1.5"), cells(matrix));
        assertEquals(List.of("n2|named|2.5", "n1|n1|1.5"), headers(matrix.rows));
    }

    @Test
    void noRowsIsAnEmptyMatrix() {
        var matrix = pivot(List.of(), "rows", "exposure", "columns", "trait");
        assertEquals(List.of(), matrix.rows);
        assertEquals(List.of(), matrix.columns);
        assertEquals(List.of(), matrix.cells);
        assertEquals(Map.of("rows", 0L, "columns", 0L), matrix.omitted);
    }
}
