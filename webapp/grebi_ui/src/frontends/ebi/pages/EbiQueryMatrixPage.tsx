import { useEffect, useState } from "react";
import { useParams } from "react-router-dom";
import { Typography } from "@mui/material";
import { get } from "../../../app/api";
import { useEmbedded } from "../../../app/embedded";
import addLinksToText from "../../../addLinksToText";
import ErrorMessage from "../../../components/ErrorMessage";
import QuestionText from "../../../components/query/QuestionText";
import TemplateMatrix from "../../../components/query/TemplateMatrix";
import { QueryTemplate } from "../../../model/QueryTemplate";
import EbiBreadcrumbsBar from "../EbiBreadcrumbsBar";

/**
 * The matrix view of a query template, at /graphs/:graph/queries/:queryid/matrix
 * and inside <grebi-matrix>: the template's rows pivoted over two of its
 * result columns. The query string names the axes (`rows`, `columns`), what a
 * cell holds (`cells`) and the template's parameters, as the query page's
 * does; a result column in it narrows the rows to the values given, several
 * separated by commas, and `q` narrows them by free text.
 */
export default function EbiQueryMatrixPage() {
  const params = useParams();
  const graph: string | undefined = params.graph;
  const queryid: string | undefined = params.queryid;

  const [queryTemplate, setQueryTemplate] = useState<QueryTemplate | undefined>(undefined);
  const [error, setError] = useState<any>(null);
  const embedded = useEmbedded();

  useEffect(() => {
    setError(null);
    setQueryTemplate(undefined);
    get<QueryTemplate>(`api/v1/graphs/${graph}/query_templates/${queryid}`)
      .then((r) => setQueryTemplate(r))
      .catch(setError);
  }, [graph, queryid]);

  if (!graph || !queryid) {
    throw new Error("??");
  }

  const breadcrumbs = [
    { url: `/graphs`, label: "Graphs" },
    { url: `/graphs/${graph}/queries`, label: "Queries" },
    { url: `/graphs/${graph}/queries/${queryid}`, label: <code>{queryid}</code> },
    { url: `/graphs/${graph}/queries/${queryid}/matrix`, label: "Matrix" },
  ];

  return (
    <div>
      <EbiBreadcrumbsBar graph={graph} entries={breadcrumbs} />
      <main className="container mx-auto px-4 h-fit pt-2">
        {error && <ErrorMessage what="The query template" error={error} />}

        {!queryTemplate && !error && <div className="spinner-default w-7 h-7" />}

        {queryTemplate && (
          <div>
            <Typography variant={embedded ? "h5" : "h4"} sx={{ mt: 3 }}>
              {addLinksToText(queryTemplate.title, graph)}
            </Typography>
            <QuestionText question={queryTemplate.question} />
            <TemplateMatrix graph={graph} template={queryTemplate} />
          </div>
        )}
      </main>
    </div>
  );
}
