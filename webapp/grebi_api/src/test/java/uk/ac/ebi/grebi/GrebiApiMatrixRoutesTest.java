package uk.ac.ebi.grebi;

import com.google.gson.JsonParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.domain.Sort;
import uk.ac.ebi.grebi.db.MaterialisedBuild;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** The matrix of a query template: from its materialised table, from a live run, as CSV, and what is refused. */
class GrebiApiMatrixRoutesTest {

    TestApp app;

    @BeforeEach
    void start() {
        app = TestApp.start();
    }

    @AfterEach
    void stop() {
        app.close();
    }

    static Map<String, Object> node(String id, String name) {
        return TestApp.row("grebi:nodeId", id, "grebi:name", List.of(name));
    }

    /** A row of studies_by_trait as a live run returns it. */
    static Map<String, Object> study(String trait, String accession, Double pValue) {
        return TestApp.row("trait", node("mondo:" + trait, trait), "study", node(accession, "study " + accession),
            "study_accession", accession, "p_value", pValue, "edge_id", "e-" + accession);
    }

    static Matrix aMatrix() {
        var matrix = new Matrix("count");
        matrix.rows.add(new Matrix.Header("mondo:0005083", "psoriasis", 3L));
        matrix.columns.add(new Matrix.Header("rs1", "rs1", 2L));
        matrix.columns.add(new Matrix.Header("rs2", "rs2", 1L));
        matrix.cells.add(new Matrix.Cell(0, 0, 2L));
        matrix.cells.add(new Matrix.Cell(0, 1, 1L));
        matrix.omitted.put("rows", 4L);
        matrix.facetFieldToCounts = Map.of("trait", Map.of("psoriasis", 3L));
        return matrix;
    }

    String error(String path) {
        var res = app.get(path);
        assertEquals(400, res.status(), path);
        assertEquals("application/json", res.header("content-type"), path);
        return res.json().getAsJsonObject().get("error").getAsString();
    }

    @Test
    @SuppressWarnings("unchecked")
    void aMaterialisedTemplateIsPivotedInPostgresWithItsParametersAndNarrowing() {
        when(app.postgres.pivotMaterialisedParameterised(eq("g1"), any(), any(), any(), any(), any(), any())).thenReturn(aMatrix());

        var res = app.get("/api/v1/graphs/g1/query/snps_by_trait_materialised/matrix"
            + "?rows=trait&columns=snp&cells=distinct:snp&maxRows=5&trait_id=efo:1&trait=psoriasis&trait=asthma&q=rs");
        assertEquals(200, res.status());
        assertEquals("application/json", res.header("content-type"));
        assertEquals(JsonParser.parseString("""
            {"rows": [{"key": "mondo:0005083", "name": "psoriasis", "total": 3}],
             "columns": [{"key": "rs1", "name": "rs1", "total": 2}, {"key": "rs2", "name": "rs2", "total": 1}],
             "cells": [{"row": 0, "column": 0, "value": 2}, {"row": 0, "column": 1, "value": 1}],
             "omitted": {"rows": 4, "columns": 0},
             "cells_kind": "count",
             "facetFieldToCounts": {"trait": {"psoriasis": 3}}}
            """), res.json(), "no `truncated`: the whole table was pivoted");

        var build = ArgumentCaptor.forClass(MaterialisedBuild.class);
        var params = ArgumentCaptor.forClass(Map.class);
        var filters = ArgumentCaptor.forClass(Map.class);
        var request = ArgumentCaptor.forClass(MatrixRequest.class);
        verify(app.postgres).pivotMaterialisedParameterised(eq("g1"), argThat(t -> t.id.equals("snps_by_trait_materialised")),
            build.capture(), params.capture(), eq("rs"), filters.capture(), request.capture());
        assertEquals("matq_g1_snps_by_trait", build.getValue().table);
        assertEquals(Map.of("trait_id", List.of("efo:1")), params.getValue(), "the template parameter");
        assertEquals(Map.of("trait", List.of("psoriasis", "asthma")), filters.getValue(), "a result column narrows");
        assertEquals("trait", request.getValue().rows);
        assertEquals("snp", request.getValue().columns);
        assertEquals("distinct:snp", request.getValue().cellsKind());
        assertEquals(5, request.getValue().maxRows);
        assertEquals(30, request.getValue().maxColumns);
        verify(app.cypher, never()).runQueryFromTemplateLimited(any(), any(), any(), any(), anyLong());
    }

    @Test
    @SuppressWarnings("unchecked")
    void aParameterLeftOutOfATableNarrowsNothing() {
        when(app.postgres.pivotMaterialisedParameterised(eq("g1"), any(), any(), any(), any(), any(), any())).thenReturn(aMatrix());

        var res = app.get("/api/v1/graphs/g1/query/snps_by_trait_materialised/matrix?rows=trait&columns=snp");
        assertEquals(200, res.status());

        var params = ArgumentCaptor.forClass(Map.class);
        verify(app.postgres).pivotMaterialisedParameterised(eq("g1"), argThat(t -> t.id.equals("snps_by_trait_materialised")),
            any(), params.capture(), any(), any(), any());
        assertEquals(Map.of(), params.getValue(), "no parameter: the whole table is pivoted");
    }

    @Test
    void aTemplateWithoutATableIsPivotedOverTheRowsOfALiveRun() {
        when(app.cypher.runQueryFromTemplateLimited(eq("g1"), any(), any(), any(), anyLong())).thenReturn(List.of(
            study("psoriasis", "GCST1", 0.5), study("psoriasis", "GCST2", 0.25), study("asthma", "GCST1", 1.0)));

        var res = app.get("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study_accession&trait_id=mondo:0005083");
        assertEquals(200, res.status());
        assertEquals(JsonParser.parseString("""
            {"rows": [{"key": "mondo:psoriasis", "name": "psoriasis", "total": 2}, {"key": "mondo:asthma", "name": "asthma", "total": 1}],
             "columns": [{"key": "GCST1", "name": "GCST1", "total": 2}, {"key": "GCST2", "name": "GCST2", "total": 1}],
             "cells": [{"row": 0, "column": 0, "value": 1}, {"row": 0, "column": 1, "value": 1}, {"row": 1, "column": 0, "value": 1}],
             "omitted": {"rows": 0, "columns": 0},
             "cells_kind": "count",
             "facetFieldToCounts": {},
             "truncated": false}
            """), res.json());
        // every row a client could page through, and one more to tell whether there are others; in the default order
        verify(app.cypher).runQueryFromTemplateLimited(eq("g1"), argThat(t -> t.id.equals("studies_by_trait")),
            eq(Map.of("trait_id", List.of("mondo:0005083"))), eq(Sort.by(Sort.Direction.ASC, "trait")),
            eq(ResourceLimits.DEFAULT_MAX_PAGE_OFFSET + 1));

        // a sum over a float column of the template
        var sums = app.get("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study&cells=sum:p_value&trait_id=x").json().getAsJsonObject();
        assertEquals("sum:p_value", sums.get("cells_kind").getAsString());
        assertEquals(1.0, sums.getAsJsonArray("rows").get(0).getAsJsonObject().get("total").getAsDouble());
        assertEquals("mondo:asthma", sums.getAsJsonArray("rows").get(0).getAsJsonObject().get("key").getAsString());
    }

    @Test
    void aLiveRunLongerThanPagingReachesIsTruncated() {
        var rows = new ArrayList<Map<String, Object>>();
        for (int i = 0; i <= ResourceLimits.DEFAULT_MAX_PAGE_OFFSET; i++) {
            rows.add(study("psoriasis", "GCST" + (i % 7), null));
        }
        when(app.cypher.runQueryFromTemplateLimited(eq("g1"), any(), any(), any(), anyLong())).thenReturn(rows);

        var matrix = app.get("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study&trait_id=x").json().getAsJsonObject();
        assertTrue(matrix.get("truncated").getAsBoolean());
        assertEquals(ResourceLimits.DEFAULT_MAX_PAGE_OFFSET, matrix.getAsJsonArray("rows").get(0).getAsJsonObject().get("total").getAsLong(),
            "the matrix is of the rows read, without the one that showed there are more");
    }

    @Test
    void aMaterialisedTemplateIsPivotedLiveOnAGraphWithoutItsTable() {
        when(app.cypher.runQueryFromTemplateLimited(eq("g2"), any(), any(), any(), anyLong())).thenReturn(List.of());
        var res = app.get("/api/v1/graphs/g2/query/snps_by_trait_materialised/matrix?rows=trait&columns=snp&trait_id=efo:1");
        assertEquals(200, res.status());
        assertFalse(res.json().getAsJsonObject().get("truncated").getAsBoolean());
        verify(app.postgres, never()).pivotMaterialisedParameterised(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    void aTemplateWithoutParametersHasAMatrixOfItsWholeResult() {
        var template = new uk.ac.ebi.grebi.repo.QueryTemplate();
        template.id = "everything";
        template.result_columns = new ArrayList<>();
        for (String id : List.of("kind", "source")) {
            var column = new uk.ac.ebi.grebi.repo.QueryTemplate.ResultColumn();
            column.column_id = id;
            column.column_type = "string";
            template.result_columns.add(column);
        }
        when(app.cypher.runQueryFromTemplateLimited(eq("g1"), any(), any(), any(), anyLong())).thenReturn(List.of(
            TestApp.row("kind", "gene", "source", "HGNC"), TestApp.row("kind", "gene", "source", "HGNC"), TestApp.row("kind", "disease", "source", "MONDO")));

        var matrix = GrebiApi.serveQueryMatrix(app.cypher, app.postgres, app.metadata, ResourceLimits.get(), "g1", template,
            Map.of("rows", List.of("kind"), "columns", List.of("source")));
        assertEquals(List.of("gene", "disease"), matrix.rows.stream().map(h -> h.name).toList());
        assertEquals(2L, matrix.rows.get(0).total);
        verify(app.cypher).runQueryFromTemplateLimited(eq("g1"), any(), eq(Map.of()), any(), anyLong());

        var refused = assertThrows(io.javalin.http.BadRequestResponse.class, () -> GrebiApi.serveQueryMatrix(
            app.cypher, app.postgres, app.metadata, ResourceLimits.get(), "g1", template,
            Map.of("rows", List.of("kind"), "columns", List.of("source"), "nope", List.of("1"))));
        assertEquals("Unknown parameter nope for query template everything, which has none", refused.getMessage());
    }

    @Test
    void aTableFromBeforeNodeIdsWereStoredIsNotPivotedInSql() {
        // the same build without closure_key: its node columns have no "<col>_nid" to key an axis by
        when(app.metadata.getMetadata("g1")).thenAnswer(inv -> {
            var metadata = TestApp.graphMetadata("g1");
            metadata.get("materialised_templates").getAsJsonArray().get(0).getAsJsonObject().remove("closure_key");
            return metadata;
        });
        when(app.cypher.runQueryFromTemplateLimited(eq("g1"), any(), any(), any(), anyLong())).thenReturn(List.of());

        assertEquals(200, app.get("/api/v1/graphs/g1/query/snps_by_trait_materialised/matrix?rows=trait&columns=snp&trait_id=efo:1").status());
        verify(app.cypher).runQueryFromTemplateLimited(eq("g1"), any(), any(), any(), anyLong());
        verify(app.postgres, never()).pivotMaterialisedParameterised(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    void theMatrixAsCsvIsAWideTableDownload() {
        when(app.postgres.pivotMaterialisedParameterised(eq("g1"), any(), any(), any(), any(), any(), any())).thenReturn(aMatrix());

        var res = app.get("/api/v1/graphs/g1/query/snps_by_trait_materialised/matrix.csv?rows=trait&columns=snp&trait_id=efo:1");
        assertEquals(200, res.status());
        assertTrue(res.header("content-type").startsWith("text/csv"), res.header("content-type"));
        assertEquals("attachment; filename=\"snps_by_trait_materialised_matrix.csv\"", res.header("content-disposition"));
        assertEquals("trait,trait_name,rs1,rs2\nmondo:0005083,psoriasis,2,1\n", res.body());

        // refused as the JSON is
        assertEquals(400, app.get("/api/v1/graphs/g1/query/snps_by_trait_materialised/matrix.csv?columns=snp&trait_id=efo:1").status());
    }

    @Test
    void whatTheTemplateCannotGiveIsRefusedBeforeAnythingRuns() {
        var materialised = "/api/v1/graphs/g1/query/snps_by_trait_materialised/matrix?trait_id=efo:1&";
        assertEquals("rows is required: the result column whose values are the rows of the matrix", error(materialised + "columns=snp"));
        assertEquals("rows and columns must be two different columns", error(materialised + "rows=snp&columns=snp"));
        assertEquals("columns: the query has no result column gene", error(materialised + "rows=snp&columns=gene"));
        assertEquals("rows may be given only once", error(materialised + "rows=snp&rows=trait&columns=snp"));
        assertEquals("columns: an axis is a GraphNodeId, string or DatasourceList column; p_value is of type float",
            error(materialised + "rows=snp&columns=p_value"));
        assertEquals("cells: sum adds up an int or float column; snp is of type GraphNodeId",
            error(materialised + "rows=snp&columns=trait&cells=sum:snp"));
        assertEquals("maxRows must be between 1 and 200", error(materialised + "rows=snp&columns=trait&maxRows=1000"));
        assertEquals("Unknown parameter nope for query template snps_by_trait_materialised; its parameters are: trait_id",
            error(materialised + "rows=snp&columns=trait&nope=1"));
        // a live run needs every parameter (a table does not: see aParameterLeftOutOfATableNarrowsNothing)
        assertEquals("Parameter trait_id is required but not provided",
            error("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study"));
        // a parameter has one value, from a table or live
        assertEquals("Parameter trait_id may be given only once", error(materialised + "rows=snp&columns=trait&trait_id=efo:2"));
        assertEquals("Parameter trait_id may be given only once",
            error("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study&trait_id=x&trait_id=y"));

        // narrowing by a result column takes the typed table
        assertEquals("study is a result column, and narrowing by one needs a materialised table of studies_by_trait to pivot, which graph g1 does not have",
            error("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study_accession&trait_id=x&study=GCST1"));
        // the columns of a template without a table are those it declares
        assertEquals("rows: an axis is a GraphNodeId, string or DatasourceList column; edge_id is of type EdgeId",
            error("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=edge_id&columns=study&trait_id=x"));

        verifyNoInteractions(app.cypher);
        verify(app.postgres, never()).pivotMaterialisedParameterised(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    void aTemplateThatCannotBeServedHasNoMatrix() {
        assertEquals(404, app.get("/api/v1/graphs/g1/query/nope/matrix?rows=a&columns=b").status());
        assertEquals(404, app.get("/api/v1/graphs/g2/query/studies_by_trait/matrix?rows=trait&columns=study&trait_id=x").status(),
            "a template of another graph");
        try (var noCypher = TestApp.startWithoutCypher()) {
            var res = noCypher.get("/api/v1/graphs/g1/query/studies_by_trait/matrix?rows=trait&columns=study&trait_id=x");
            assertEquals(404, res.status());
            assertTrue(res.json().getAsJsonObject().get("error").getAsString()
                .startsWith("Query template studies_by_trait has no materialised table in graph g1"));
        }
    }
}
