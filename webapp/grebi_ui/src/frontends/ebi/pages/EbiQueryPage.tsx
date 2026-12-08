import { useLocation, useNavigate, useParams, useSearchParams } from "react-router-dom";
import MaterialisedQueryTable from "../../../components/matq/MaterialisedQueryTable";
import EbiBreadcrumbsBar from "../EbiBreadcrumbsBar";
import { useEffect, useState } from "react";
import { Link, Typography } from "@mui/material";
import ResultsTable from "../../../components/matq/ResultsTable";
import { QueryTemplate } from "../../../model/QueryTemplate";
import {get} from "../../../app/api";
import addLinksToText from "../../../addLinksToText";
import QueryInterface from "../../../components/query/QueryInterface";
import QueryQuestion from "../../../components/query/QueryQuestion";
import QuestionText from "../../../components/query/QuestionText";
import ErrorMessage from "../../../components/ErrorMessage";
import { useEmbedded } from "../../../app/embedded";

export default function EbiQueriesPage() {

  let params = useParams();
  let [searchParams, setSearchParams] = useSearchParams();
  const graph:string|undefined = params.graph
  const queryid:string|undefined = params.queryid

  const [queryTemplate, setQueryTemplate] = useState<QueryTemplate|undefined>(undefined)
  const [error, setError] = useState<any>(null)
  const embedded = useEmbedded()

  // Inside a widget given every parameter the results stand alone: the widget
  // is the answer. The inputs appear when a parameter is missing, or on request
  // with inputs=true. The site always shows them, with the generated code.
  const everyParamGiven = !!queryTemplate && (queryTemplate.params || []).every(
    (p) => (searchParams.get(p.param_id) ?? p.param_default ?? "") !== ""
  )
  const showInputs = !embedded || searchParams.get("inputs") === "true" || !everyParamGiven

  // The results are a table or a matrix, as tabs of this page; which is in the
  // address (/matrix), so that either can be linked to. Picking the other
  // keeps the query string and puts the inputs as submitted into it.
  const location = useLocation()
  const navigate = useNavigate()
  const view = location.pathname.replace(/\/+$/, "").endsWith("/matrix") ? "matrix" as const : "table" as const
  function showView(next: "table" | "matrix", submitted: Record<string, any>) {
    const query = new URLSearchParams(searchParams)
    for (const p of queryTemplate?.params || []) {
      query.delete(p.param_id)
    }
    for (const [key, value] of Object.entries(submitted || {})) {
      if (value !== undefined && value !== null && value !== "") {
        query.set(key, String(value))
      }
    }
    const asked = query.toString()
    navigate(`/graphs/${graph}/queries/${queryid}` + (next === "matrix" ? "/matrix" : "") + (asked ? `?${asked}` : ""))
  }

    useEffect(() => {
        setError(null)
        get<QueryTemplate>(`api/v1/graphs/${graph}/query_templates/${queryid}`)
            .then(r => setQueryTemplate(r))
            .catch(setError);
    }, [graph, queryid]);

  if(!graph || !queryid) {
    throw new Error("??");
  }

  let breadcrumbs = [
    { url: `/graphs`, label: "Graphs" },
    { url: `/graphs/${graph}/queries`, label: "Queries" },
    { url: `/graphs/${graph}/queries/${queryid}`, label: <code>{queryid}</code> }
  ]

    return (
        <div>
        <EbiBreadcrumbsBar graph={graph} entries={breadcrumbs} />
        <main className="container mx-auto px-4 h-fit pt-2">

          { error && <ErrorMessage what="The query template" error={error} /> }

          { !queryTemplate && !error &&
            <div className="spinner-default w-7 h-7" />
          }

          { queryTemplate &&
            <div>
              <Typography variant={embedded ? "h5" : "h4"} sx={{ mt: 3 }}>{addLinksToText(queryTemplate.title, graph)}</Typography>
              <QuestionText question={queryTemplate.question} />
              <QueryInterface graph={graph} queryTemplate={queryTemplate} showSource={!embedded} showInputs={showInputs}
                // a widget is one view or the other (<grebi-query>, <grebi-matrix>): the site has both as tabs
                view={embedded ? "table" : view} onView={embedded ? undefined : showView}
                sidebar={
                showInputs && queryTemplate.examples && queryTemplate.examples.length > 0 ? (
                  <div>
                    <Typography variant="subtitle2" className="text-gray-500 mb-2">Examples</Typography>
                    <div className="flex flex-col gap-2 mt-2">
                      {queryTemplate.examples.map((example, idx) => (
                        <div
                          key={idx}
                          className="text-left text-sm hover:bg-blue-50 rounded px-2 py-1.5 transition-colors cursor-pointer"
                          onClick={() => {
                            const qs = new URLSearchParams(example.params);
                            setSearchParams(qs);
                          }}
                        >
                          <QueryQuestion graph={graph} template={queryTemplate} exampleIndex={idx} readOnly={true} fontSize="0.85rem" />
                        </div>
                      ))}
                    </div>
                  </div>
                ) : undefined
              } />
            </div>
          }


        </main>
        </div>
    );
}

