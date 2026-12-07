package uk.ac.ebi.grebi;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonParser;

import uk.ac.ebi.grebi.db.GrebiPostgresClient;
import uk.ac.ebi.grebi.db.GrebiPostgresClient.ClosureParam;
import uk.ac.ebi.grebi.db.GrebiPostgresClient.FacetField;
import uk.ac.ebi.grebi.db.GrebiPostgresClient.FacetKind;
import uk.ac.ebi.grebi.db.MaterialisedBuild;

import java.sql.Connection;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The matrix of a materialised template, pivoted in PostgreSQL: the real
 * GrebiPostgresClient against a live Postgres, over a small typed table of the
 * layout the dataload writes. The table holds the rows of MatrixPivotTest, so
 * every matrix is also held to the one computed from those rows in Java.
 *
 * Skipped unless GREBI_TEST_POSTGRES=true, with GREBI_POSTGRES_* pointing at a
 * reachable server, as MaterialisedClosureServingTest is:
 *   GREBI_TEST_POSTGRES=true GREBI_POSTGRES_HOST=127.0.0.1 GREBI_POSTGRES_PORT=54329 \
 *   GREBI_POSTGRES_USER=grebi GREBI_POSTGRES_DB=grebi \
 *   mvn test -Dtest=MatrixServingTest
 */
class MatrixServingTest {

    static final String GRAPH = "itmatrix";
    static final String TABLE = "matq_" + GRAPH + "_studies";
    static final String THINGS_TABLE = "matq_" + GRAPH + "_things";
    static GrebiPostgresClient pg;
    static MaterialisedBuild build;
    static MaterialisedBuild things;   // MatrixPivotTest.THINGS: a node without a name, weights that are not numbers

    static final List<FacetField> FACETS = List.of(
            new FacetField("exposure", FacetKind.NODE_NAME),
            new FacetField("resource", FacetKind.SCALAR));

    static boolean enabled() {
        return "true".equalsIgnoreCase(System.getenv("GREBI_TEST_POSTGRES"));
    }

    @BeforeAll
    static void setup() throws Exception {
        assumeTrue(enabled(), "GREBI_TEST_POSTGRES not set; skipping Postgres integration test");
        pg = new GrebiPostgresClient();

        build = MaterialisedBuild.fromMetadata(JsonParser.parseString(
                "{\"id\":\"studies\",\"table\":\"" + TABLE + "\",\"mode\":\"full\",\"closure_key\":\"nid\",\"columns\":["
                + "{\"column_id\":\"trait\",\"column_type\":\"GraphNodeId\",\"facet\":true},"
                + "{\"column_id\":\"exposure\",\"column_type\":\"GraphNodeId\",\"facet\":true},"
                + "{\"column_id\":\"study\",\"column_type\":\"GraphNodeId\"},"
                + "{\"column_id\":\"resource\",\"column_type\":\"string\",\"facet\":true},"
                + "{\"column_id\":\"ds\",\"column_type\":\"DatasourceList\"},"
                + "{\"column_id\":\"score\",\"column_type\":\"float\"},"
                + "{\"column_id\":\"n\",\"column_type\":\"int\"}],"
                + "\"params\":[{\"param_id\":\"exposure_id\",\"filters_column\":\"exposure\",\"closure\":\"descendants\",\"param_type\":\"SourceId\"}]}"));

        things = MaterialisedBuild.fromMetadata(JsonParser.parseString(
                "{\"id\":\"things\",\"table\":\"" + THINGS_TABLE + "\",\"mode\":\"full\",\"closure_key\":\"nid\",\"columns\":["
                + "{\"column_id\":\"thing\",\"column_type\":\"GraphNodeId\"},"
                + "{\"column_id\":\"kind\",\"column_type\":\"string\"},"
                + "{\"column_id\":\"weight\",\"column_type\":\"float\"}]}"));

        try (Connection conn = pg.getConnection(); Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS \"" + THINGS_TABLE + "\"");
            st.execute("CREATE TABLE \"" + THINGS_TABLE + "\" (row_number INT NOT NULL, thing_nid TEXT, thing_name TEXT,"
                    + " kind TEXT, weight double precision, payload BYTEA NOT NULL)");
            try (var insert = conn.prepareStatement("INSERT INTO \"" + THINGS_TABLE + "\" VALUES (?,?,?,?,?,convert_to('{}','UTF8'))")) {
                int rowNumber = 0;
                for (var row : MatrixPivotTest.THINGS) {
                    insert.setInt(1, ++rowNumber);
                    var node = (Map<?, ?>) row.get("thing");
                    insert.setString(2, ((String) node.get("grebi:nodeId")).substring("g1:".length()));
                    insert.setString(3, node.get("grebi:name") == null ? null : (String) ((List<?>) node.get("grebi:name")).get(0));
                    insert.setString(4, (String) row.get("kind"));
                    insert.setDouble(5, (Double) row.get("weight"));
                    insert.executeUpdate();
                }
            }

            st.execute("DROP TABLE IF EXISTS \"nodes_" + GRAPH + "\"");
            st.execute("DROP TABLE IF EXISTS \"edges_" + GRAPH + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + TABLE + "\"");
            st.execute("CREATE TABLE \"nodes_" + GRAPH + "\" (\"grebi:nodeId\" TEXT, \"grebi:sourceIds\" TEXT[])");
            st.execute("CREATE TABLE \"edges_" + GRAPH + "\" (\"grebi:type\" TEXT, \"grebi:fromNodeId\" TEXT, \"grebi:toNodeId\" TEXT)");
            // the exposures under their root (broad_match points descendant -> ancestor)
            st.execute("INSERT INTO \"nodes_" + GRAPH + "\" VALUES ('ecto:root', ARRAY['ecto:root']),"
                    + "('ecto:smoking', ARRAY['ecto:smoking']),('ecto:lithium', ARRAY['ecto:lithium'])");
            st.execute("INSERT INTO \"edges_" + GRAPH + "\" VALUES "
                    + "('biolink:broad_match','ecto:smoking','ecto:root'),('biolink:broad_match','ecto:lithium','ecto:root')");

            // The typed table the pgcopy writer produces: a node is its id and its name.
            st.execute("CREATE TABLE \"" + TABLE + "\" (row_number INT NOT NULL,"
                    + " trait_nid TEXT, trait_name TEXT, exposure_nid TEXT, exposure_name TEXT, study_nid TEXT, study_name TEXT,"
                    + " resource TEXT, ds TEXT[] NOT NULL DEFAULT '{}', score double precision, n bigint,"
                    + " payload BYTEA NOT NULL)");
            st.execute("CREATE INDEX ON \"" + TABLE + "\" (exposure_nid)");
            try (var insert = conn.prepareStatement("INSERT INTO \"" + TABLE + "\" VALUES (?,?,?,?,?,?,?,?,?,?,?,convert_to('{}','UTF8'))")) {
                int rowNumber = 0;
                for (var row : MatrixPivotTest.ROWS) {
                    insert.setInt(1, ++rowNumber);
                    setNode(insert, 2, row.get("trait"));
                    setNode(insert, 4, row.get("exposure"));
                    setNode(insert, 6, row.get("study"));
                    insert.setString(8, (String) row.get("resource"));
                    insert.setArray(9, conn.createArrayOf("text", ((List<?>) row.get("ds")).toArray()));
                    insert.setObject(10, row.get("score"), java.sql.Types.DOUBLE);
                    insert.setObject(11, row.get("n"), java.sql.Types.BIGINT);
                    insert.executeUpdate();
                }
            }
        }
    }

    /** A node of MatrixPivotTest's rows as the typed table stores it: its bare id and its name. */
    private static void setNode(java.sql.PreparedStatement insert, int at, Object node) throws Exception {
        if (node == null) {
            insert.setNull(at, java.sql.Types.VARCHAR);
            insert.setNull(at + 1, java.sql.Types.VARCHAR);
            return;
        }
        var map = (Map<?, ?>) node;
        insert.setString(at, ((String) map.get("grebi:nodeId")).substring("g1:".length()));
        insert.setString(at + 1, (String) ((List<?>) map.get("grebi:name")).get(0));
    }

    static MatrixRequest request(String... keysAndValues) {
        var query = new LinkedHashMap<String, List<String>>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            query.put(keysAndValues[i], List.of(keysAndValues[i + 1]));
        }
        return MatrixRequest.parse(query, column -> build.column(column) == null ? null : build.columnType(column));
    }

    static Matrix narrowed(String exposureRoot, String searchText, Map<String, List<String>> filters, String... keysAndValues) {
        return pg.pivotMaterialisedParameterised(GRAPH, build,
                List.of(new ClosureParam("exposure", "descendants", exposureRoot)),
                searchText, filters, FACETS, request(keysAndValues));
    }

    static Matrix pivot(String... keysAndValues) {
        return narrowed("ecto:root", null, null, keysAndValues);
    }

    static List<String> headers(List<Matrix.Header> headers) {
        return MatrixPivotTest.headers(headers);
    }

    static List<String> cells(Matrix matrix) {
        return MatrixPivotTest.cells(matrix);
    }

    @Test
    void theMatrixInSqlIsTheMatrixOfTheSameRowsInJava() {
        assumeTrue(enabled());
        for (String[] asked : new String[][]{
                {"rows", "exposure", "columns", "trait"},
                {"rows", "trait", "columns", "exposure"},
                {"rows", "exposure", "columns", "trait", "cells", "distinct:study"},
                {"rows", "exposure", "columns", "resource", "cells", "distinct:study"},
                {"rows", "resource", "columns", "trait", "cells", "distinct:resource"},
                {"rows", "exposure", "columns", "ds"},
                {"rows", "ds", "columns", "resource", "cells", "distinct:study"},
                {"rows", "exposure", "columns", "trait", "cells", "sum:score"},
                {"rows", "exposure", "columns", "resource", "cells", "sum:n"},
                {"rows", "exposure", "columns", "trait", "maxRows", "1", "maxColumns", "2"},
                {"rows", "study", "columns", "ds", "maxRows", "2", "maxColumns", "1"}}) {
            String what = String.join(" ", asked);
            var expected = MatrixPivotTest.pivot(MatrixPivotTest.ROWS, asked);
            var actual = pivot(asked);
            assertEquals(headers(expected.rows), headers(actual.rows), what);
            assertEquals(headers(expected.columns), headers(actual.columns), what);
            assertEquals(cells(expected), cells(actual), what);
            assertEquals(expected.omitted, actual.omitted, what);
            assertEquals(expected.cells_kind, actual.cells_kind, what);
        }
    }

    @Test
    void aStudyAnnotatedTwiceIsOneStudy() {
        assumeTrue(enabled());
        // S1 has two rows for smoking and COPD, from its record and from its publication
        assertEquals(List.of("smoking x COPD = 3", "smoking x asthma = 1", "lithium x bipolar = 1"),
                cells(pivot("rows", "exposure", "columns", "trait")));
        var studies = pivot("rows", "exposure", "columns", "trait", "cells", "distinct:study");
        assertEquals(List.of("smoking x COPD = 2", "smoking x asthma = 1", "lithium x bipolar = 1"), cells(studies));
        // a node is keyed by its id and named by its name; the totals order the axes, then the names
        assertEquals(List.of("ecto:smoking|smoking|3", "ecto:lithium|lithium|1"), headers(studies.rows));
        assertEquals(List.of("mondo:COPD|COPD|2", "mondo:asthma|asthma|1", "mondo:bipolar|bipolar|1"), headers(studies.columns));
        assertEquals("distinct:study", studies.cells_kind);
    }

    @Test
    void theGreatestTotalsAreKeptAndTheRestCounted() {
        assumeTrue(enabled());
        var matrix = pivot("rows", "exposure", "columns", "trait", "maxRows", "1", "maxColumns", "2");
        assertEquals(List.of("ecto:smoking|smoking|4"), headers(matrix.rows));
        assertEquals(List.of("mondo:COPD|COPD|3", "mondo:asthma|asthma|1"), headers(matrix.columns));
        assertEquals(List.of("smoking x COPD = 3", "smoking x asthma = 1"), cells(matrix));
        assertEquals(Map.of("rows", 1L, "columns", 1L), matrix.omitted);
    }

    @Test
    void aListColumnAndASumSpanAndFillAMatrix() {
        assumeTrue(enabled());
        var byDatasource = pivot("rows", "exposure", "columns", "ds");
        assertEquals(List.of("GWAS|GWAS|4", "ai_anno|ai_anno|2", "MetaboLights|MetaboLights|1", "PRIDE|PRIDE|1"), headers(byDatasource.columns));
        assertEquals(List.of("smoking x GWAS = 3", "smoking x ai_anno = 2", "smoking x PRIDE = 1",
                "lithium x GWAS = 1", "lithium x MetaboLights = 1"), cells(byDatasource));

        var scores = pivot("rows", "exposure", "columns", "trait", "cells", "sum:score");
        assertEquals(List.of("lithium x bipolar = 4.0", "smoking x COPD = 3.5", "smoking x asthma = 0.25"), cells(scores));
        // a whole number for an int column, and no cell where no row has a value
        var counts = pivot("rows", "exposure", "columns", "resource", "cells", "sum:n");
        assertEquals(List.of("lithium x GWAS Catalog = 9", "lithium x MetaboLights = 10", "smoking x GWAS Catalog = 6"), cells(counts));
    }

    @Test
    void theParametersAndTheNarrowingOfAQueryApply() {
        assumeTrue(enabled());
        // the closure of the parameter: smoking alone
        var smoking = narrowed("ecto:smoking", null, null, "rows", "exposure", "columns", "trait");
        assertEquals(List.of("ecto:smoking|smoking|4"), headers(smoking.rows));

        // a facet value: a node by its name, a string by itself
        var copd = narrowed("ecto:root", null, Map.of("trait", List.of("COPD")), "rows", "exposure", "columns", "resource");
        assertEquals(List.of("smoking x GWAS Catalog = 2", "smoking x PRIDE = 1"), cells(copd));
        var pride = narrowed("ecto:root", null, Map.of("resource", List.of("PRIDE", "MetaboLights")), "rows", "exposure", "columns", "trait");
        assertEquals(List.of("lithium x bipolar = 1", "smoking x COPD = 1"), cells(pride));

        // free text over the typed columns
        var text = narrowed("ecto:root", "metabolights", null, "rows", "exposure", "columns", "trait");
        assertEquals(List.of("lithium x bipolar = 1"), cells(text));
    }

    @Test
    void theFacetsAreThoseOfTheRowsTheMatrixIsMadeFrom() {
        assumeTrue(enabled());
        var all = pivot("rows", "exposure", "columns", "trait");
        assertEquals(Map.of("smoking", 4L, "lithium", 2L), all.facetFieldToCounts.get("exposure"));
        assertEquals(Map.of("GWAS Catalog", 4L, "PRIDE", 1L, "MetaboLights", 1L), all.facetFieldToCounts.get("resource"));

        // each breakdown leaves out its own selection, so that more can be ticked
        var pride = narrowed("ecto:root", null, Map.of("resource", List.of("PRIDE")), "rows", "exposure", "columns", "trait");
        assertEquals(Map.of("smoking", 1L), pride.facetFieldToCounts.get("exposure"));
        assertEquals(Map.of("GWAS Catalog", 4L, "PRIDE", 1L, "MetaboLights", 1L), pride.facetFieldToCounts.get("resource"));
    }

    static Matrix pivotThings(Map<String, List<String>> filters, String... keysAndValues) {
        var query = new LinkedHashMap<String, List<String>>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            query.put(keysAndValues[i], List.of(keysAndValues[i + 1]));
        }
        var request = MatrixRequest.parse(query, column -> things.column(column) == null ? null : things.columnType(column));
        return pg.pivotMaterialisedParameterised(GRAPH, things, List.of(), null, filters, List.of(), request);
    }

    @Test
    void aNodeWithoutANameIsShownAndNarrowedByItsId() {
        assumeTrue(enabled());
        var matrix = pivotThings(null, "rows", "thing", "columns", "kind");
        var java = MatrixPivotTest.pivotThings("rows", "thing", "columns", "kind");
        assertEquals(List.of("n1|n1|2", "n2|named|2"), headers(matrix.rows));
        assertEquals(headers(java.rows), headers(matrix.rows));
        assertEquals(cells(java), cells(matrix));

        // what a header shows is what narrows to it: the rows behind a cell are found by it
        assertEquals(List.of("n1|n1|2"), headers(pivotThings(Map.of("thing", List.of("n1")), "rows", "thing", "columns", "kind").rows));
        assertEquals(List.of("n2|named|2"), headers(pivotThings(Map.of("thing", List.of("named")), "rows", "thing", "columns", "kind").rows));
        assertEquals(2, pg.searchMaterialisedParameterised(GRAPH, things, List.of(), null,
                Map.of("thing", List.of("n1")), List.of(), null, true, 0, 100).totalCount);
        assertEquals(4, pg.searchMaterialisedParameterised(GRAPH, things, List.of(), null,
                Map.of("thing", List.of("n1", "named")), List.of(), null, true, 0, 100).totalCount);
        // the id of a node that has a name is not its name
        assertEquals(0, pg.searchMaterialisedParameterised(GRAPH, things, List.of(), null,
                Map.of("thing", List.of("n2")), List.of(), null, true, 0, 100).totalCount);
    }

    @Test
    void aSumLeavesOutWhatIsNotANumber() {
        assumeTrue(enabled());
        var matrix = pivotThings(null, "rows", "thing", "columns", "kind", "cells", "sum:weight");
        var java = MatrixPivotTest.pivotThings("rows", "thing", "columns", "kind", "cells", "sum:weight");
        assertEquals(List.of("named x b = 2.5", "n1 x a = 1.5"), cells(matrix));
        assertEquals(cells(java), cells(matrix));
        assertEquals(headers(java.rows), headers(matrix.rows));
        assertEquals(headers(java.columns), headers(matrix.columns));
    }

    @Test
    void aParameterThatNamesNothingGivesAnEmptyMatrix() {
        assumeTrue(enabled());
        var matrix = narrowed("ecto:unknown", null, null, "rows", "exposure", "columns", "trait");
        assertEquals(List.of(), matrix.rows);
        assertEquals(List.of(), matrix.columns);
        assertEquals(List.of(), matrix.cells);
        assertEquals(Map.of("rows", 0L, "columns", 0L), matrix.omitted);
        assertEquals(Map.of(), matrix.facetFieldToCounts);

        // rows match, but none has both axes
        var noText = narrowed("ecto:root", "no such text", null, "rows", "exposure", "columns", "trait");
        assertEquals(List.of(), noText.cells);
        assertEquals(Map.of("rows", 0L, "columns", 0L), noText.omitted);
    }
}
