

import { Fragment, useEffect, useMemo, useRef, useState } from "react";
import { QueryTemplate, paramSuggestFilters } from "../../model/QueryTemplate";
import QueryTopic from "../../model/QueryTopic";
import {get, getPaginated} from "../../app/api";
import NodeSelectorBox from "../NodeSelectorBox";
import { Box, Typography, FormControl, TextField, InputLabel, Button, Table, TableBody, TableCell, TableRow } from "@mui/material";
import { Link, useSearchParams } from "react-router-dom";
import GraphNodeRef from "../../model/GraphNodeRef";
import InputBadge from "./InputBadge";
import ResultsTable from "./ResultsTable";
import TemplateMatrix from "./TemplateMatrix";
import TabbedSourceView from "./TabbedSourceView";
import query2code from "./query2code";
import ErrorMessage from "../ErrorMessage";
import { axisColumns } from "./matrix";
import React from "react";


export type ResultsView = "table" | "matrix";
const RESULTS_VIEWS: ResultsView[] = ["table", "matrix"];

function sameValues(a: Record<string, any>, b: Record<string, any>): boolean {
    const keys = Object.keys(a);
    return keys.length === Object.keys(b).length && keys.every(k => k in b && String(a[k]) === String(b[k]));
}

export default function QueryInterface({
    graph,
    queryTemplate,
    sidebar,
    showSource = true,
    showInputs = true,
    view = "table",
    onView
}:{
    graph:string, queryTemplate:QueryTemplate, sidebar?:React.ReactNode,
    // the tabs of generated code and the Cypher query; a widget leaves them out
    showSource?:boolean,
    // the inputs form; a widget given every parameter shows the results alone
    showInputs?:boolean,
    // Which of the two views of the results is shown, and what to do when the
    // visitor picks the other: with onView the results have a Table tab and a
    // Matrix tab (the page keeps which in its address); without it they are
    // the table, with a link to the matrix page.
    view?:ResultsView,
    onView?:(view:ResultsView, params:Record<string,any>)=>void
}) {

    // memoised: a fresh [] each render would re-run the query-string effect forever
    const params = useMemo(() => queryTemplate.params || [], [queryTemplate])
    // the submit effect must wait for the query string to have been read once;
    // state (not a ref) so that the read and the first submit land in one render
    const [ready, setReady] = useState(false)

    let [queryParams, setQueryParams] = useSearchParams();

    let [paramValues, setParamValues] = useState<Record<string, any>>({});
    let [error, setError] = useState<any>(null);
    let [paramValuesSubmitted, setParamValuesSubmitted] = useState<Record<string, any>|undefined>(undefined);

    // what the query string last said of the inputs
    const inputsRead = useRef<string|null>(null);
    // the matrix is made when its tab is first opened, and kept from then on
    const [matrixOpened, setMatrixOpened] = useState(view === "matrix");
    useEffect(() => {
        if (view === "matrix") setMatrixOpened(true);
    }, [view]);

    useEffect(() => {

        // The query string also changes when a tab is picked or the matrix's
        // axes are: the inputs are then the visitor's, not to be read again.
        const asked = JSON.stringify(params.map(p => [p.param_id, queryParams.get(p.param_id)]));
        if (asked === inputsRead.current) {
            return;
        }
        inputsRead.current = asked;

        async function setParamsFromQueryString() {
            let initialValues: Record<string, any> = {};
            for(let param of params) {
                if (queryParams.has(param.param_id)) {
                    let valueFromQs = queryParams.get(param.param_id);

                    if (param.param_type === "SourceId") {

                        // If the parameter is a SourceId, we need to fetch the node details to display the name and type in the node selector box
                        let nodeId = queryParams.get(param.param_id);
                        if (nodeId) {
                            // Fetch the node details using the nodeId
                            let nodeDetails = new GraphNodeRef( (await getPaginated<any>(`api/v1/graphs/${graph}/nodes`, { "grebi:sourceIds": nodeId, resolve: "false" })).elements[0]);
                            initialValues[param.param_id] = nodeDetails
                        }

                    } else {
                        initialValues[param.param_id] = valueFromQs;
                    }

                } else {
                    initialValues[param.param_id] = param.param_default; // maybe undefined
                }
            }
            setParamValues(initialValues);
            setReady(true);
        }

        setParamsFromQueryString().catch(setError);

    }, [params, queryParams]);

    useEffect(() => {
        if (ready) submit()
    }, [paramValues, ready]);

    function submit() {

        const valuesToSend: Record<string, any> = {};
        for (let param of params) {
          const given = paramValues[param.param_id];
          if (queryTemplate.materialised && (given === undefined || given === "")) {
                // A query answered from its table holds the rows of every
                // value: an input left empty narrows nothing, so the page
                // opens on all of them, with the facets of all of them.
                continue;
          }
          if(given === undefined) {
                // a live query needs every input: don't submit until it has them
                return;
           }

          if (param.param_type === "SourceId") {            
            valuesToSend[param.param_id] = paramValues[param.param_id].getId().value;
          } else {
            valuesToSend[param.param_id] = paramValues[param.param_id];
          }
        }

        console.log("Submitting values:", valuesToSend);

        // the same values again are the same query: the views keep what they show and their narrowing
        setParamValuesSubmitted(prev => prev !== undefined && sameValues(prev, valuesToSend) ? prev : valuesToSend);
    }

 const hasMatrix = axisColumns(queryTemplate.result_columns).length >= 2;
 // the results have tabs when the page offers them and there is a matrix to show
 const tabbed = !!onView && hasMatrix;
 const shown: ResultsView = tabbed ? view : "table";

 let cypherSource = (queryTemplate.cypher_match_fragment || "").trim() + "\n" + (queryTemplate.cypher_return_fragment || "").trim();
 let codeSnippets = query2code(queryTemplate, graph, paramValues)

 const sourceTabs = [
   ...Object.keys(codeSnippets).map(key => ({ title: key, source: codeSnippets[key].source, lang: codeSnippets[key].lang })),
   { title: "Cypher Query", source: cypherSource, lang: "cypher" },
 ];

return (
  <Fragment>

    {error && <ErrorMessage what="The query's inputs" error={error} />}

    {(showSource || sidebar) && (
    <div className="flex gap-4 items-stretch mb-4">
      {showSource && (
        <div className="flex-1 min-w-0 flex flex-col">
          <TabbedSourceView tabs={sourceTabs} />
        </div>
      )}
      {sidebar && (
        <div className={`${showSource ? "flex-shrink-0" : "w-full"} bg-gray-50 border border-gray-200 rounded-lg p-4 overflow-y-auto`} style={showSource ? { width: 350 } : undefined}>
          {sidebar}
        </div>
      )}
    </div>
    )}

    <Box
      component="form"
    >

        {showInputs && params && params.length > 0 &&
        <Fragment>
        <Typography variant="h5" gutterBottom>
        Inputs
        </Typography>
      <Table sx={{ mb: 3, '& tr:last-child td': { borderBottom: 'none' } }}>
        <TableBody>
          {params.map((param) => (
            <TableRow key={param.param_id}>
              <TableCell
                sx={{ width: "200px", verticalAlign: "middle", fontSize:"large" }}
              >
                <InputBadge>{param.param_id}</InputBadge>
              </TableCell>
              <TableCell>
                {param.param_type === "string" && (
                  <TextField
                    fullWidth
                    variant="outlined"
                    size="small"
                    value={paramValues[param.param_id] || undefined}
                    onChange={(e) =>
                      setParamValues({
                        ...paramValues,
                        [param.param_id]: e.target.value,
                      })
                    }
                  />
                )}

                {param.param_type === "float" && (
                  <TextField
                    fullWidth
                    variant="outlined"
                    size="small"
                    type="number"
                    value={paramValues[param.param_id] || undefined}
                    onChange={(e) =>
                      setParamValues({
                        ...paramValues,
                        [param.param_id]: e.target.value,
                      })
                    }
                  />
                )}
                {param.param_type === "SourceId" && (
                  <NodeSelectorBox
                    graph={graph}
                    selectedNode={paramValues[param.param_id]}
                    onNodeSelect={(node) =>
                      setParamValues({
                        ...paramValues,
                        [param.param_id]: node,
                      })
                    }
                    onClear={() => {
                        setParamValues({
                            ...paramValues,
                            [param.param_id]: undefined,
                        });
                    }}
                    additionalParams={paramSuggestFilters(param)}
                  />
                )}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
        </Fragment>
}
    </Box>

    {paramValuesSubmitted !== undefined && <Fragment>
      <div className="flex items-baseline gap-4">
        <Typography variant="h5" gutterBottom>Results</Typography>
        {/* the same rows pivoted over two of their columns, for a template that has two to pivot over */}
        {!onView && hasMatrix &&
          <Link className="link-default text-sm" to={`/graphs/${graph}/queries/${queryTemplate.id}/matrix?${new URLSearchParams(paramValuesSubmitted)}`}>
            Matrix
          </Link>}
      </div>
      {tabbed &&
        <div role="tablist" aria-label="Results as" className="flex gap-1 border-b border-gray-300 mb-4">
          {RESULTS_VIEWS.map(v =>
            <button key={v} type="button" role="tab" id={`results-tab-${v}`} aria-selected={shown === v} aria-controls={`results-${v}`}
              className={`px-4 py-2 text-sm -mb-px border-b-2 ${shown === v ? "border-blue-600 text-blue-700 font-semibold" : "border-transparent text-gray-600 hover:text-black hover:border-gray-300"}`}
              onClick={() => shown !== v && onView!(v, paramValuesSubmitted!)}>
              {v === "table" ? "Table" : "Matrix"}
            </button>)}
        </div>}
      {/* Both views stay as they are while the other is looked at: each keeps its page, its sort and its narrowing. */}
      <div id="results-table" role={tabbed ? "tabpanel" : undefined} aria-labelledby={tabbed ? "results-tab-table" : undefined} hidden={shown !== "table"}>
        <ResultsTable graph={graph} queryId={queryTemplate.id} params={paramValuesSubmitted} resultColumns={queryTemplate.result_columns} materialised={!!queryTemplate.materialised} />
      </div>
      {tabbed && matrixOpened &&
        <div id="results-matrix" role="tabpanel" aria-labelledby="results-tab-matrix" hidden={shown !== "matrix"}>
          <TemplateMatrix graph={graph} template={queryTemplate} given={paramValuesSubmitted} />
        </div>}
    </Fragment>}
  </Fragment>
);
}



