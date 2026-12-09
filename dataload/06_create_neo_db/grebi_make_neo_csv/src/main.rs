

use std::fs::File;
use std::io::BufWriter;
use std::io::BufReader;
use std::io::Write;
use std::io::BufRead;
use std::collections::BTreeSet;
use clap::Parser;
use grebi_shared::json_lexer::JsonTokenType;
use grebi_shared::slice_materialised_edge::SlicedEdge;
use serde_json::Map;
use serde_json::Value;
use grebi_shared::slice_merged_entity::SlicedEntity;
use grebi_shared::slice_merged_entity::SlicedReified;
use grebi_shared::json_parser::JsonParser;

#[global_allocator]
static ALLOC: jemallocator::Jemalloc = jemallocator::Jemalloc;

#[derive(clap::Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {

    #[arg(long)]
    in_nodes_jsonl: String,

    #[arg(long)]
    in_edges_jsonl: String,

    #[arg(long)]
    in_graph_metadata_jsons: String,

    #[arg(long)]
    out_nodes_csv_path: String,

    #[arg(long)]
    out_edges_csv_path: String,

    #[arg(long)]
    out_id_edges_csv_path: String,

    #[arg(long)]
    add_prefix: String, // used to prepend the subgraph name like hra_kg:g:
}

fn main() -> std::io::Result<()> {

    let args = Args::parse();

    let add_prefix = args.add_prefix.as_bytes();

    let start_time = std::time::Instant::now();


    let mut all_entity_props: BTreeSet<String> = BTreeSet::new();
    let mut all_edge_props: BTreeSet<String> = BTreeSet::new();


    for f in args.in_graph_metadata_jsons.split(",") {
        let summary:Value = serde_json::from_reader(File::open(f).unwrap()).unwrap();
        for prop in summary["edge_props"].as_object().unwrap().keys() {
            all_edge_props.insert(prop.to_string());
        }
        for prop in summary["entity_props"].as_object().unwrap().keys() {
            all_entity_props.insert(prop.to_string());
        }
    }


    let mut nodes_reader = BufReader::new(File::open(args.in_nodes_jsonl).unwrap());
    let mut edges_reader = BufReader::new(File::open(args.in_edges_jsonl).unwrap());

    let nodes_file = File::create(args.out_nodes_csv_path).unwrap();
    let mut nodes_writer =
        BufWriter::with_capacity(1024*1024*32,
            &nodes_file
        );

    let edges_file = File::create(args.out_edges_csv_path).unwrap();
    let mut edges_writer =
        BufWriter::with_capacity(1024*1024*32,
            &edges_file
        );

    let id_edges_file = File::create(args.out_id_edges_csv_path).unwrap();
    let mut id_edges_writer =
        BufWriter::with_capacity(1024*1024*32,
            &id_edges_file
        );



    nodes_writer.write_all("grebi:nodeId:ID,:LABEL,grebi:datasources:string[],grebi:subgraph:string,grebi:displayType:string,grebi:curie:string".as_bytes()).unwrap();
    for prop in &all_entity_props {
        if prop.starts_with("embedding:") {
            continue;
        }
        nodes_writer.write_all(b",\"").unwrap();
        nodes_writer.write_all(prop.as_bytes()).unwrap();
        nodes_writer.write_all(b":string[]\"").unwrap();
    }
    nodes_writer.write_all("\n".as_bytes()).unwrap();


    // edge_id is written bare, without the subgraph that goes before the node
    // ids. Neo4j keeps a string of up to a few dozen characters in the
    // property record itself, and a longer one in a record of the string
    // store. An edge id is 40 hexadecimal characters, which stay in the
    // property record; with "ebi_monarch_xspecies:" before it, it was 61, and
    // in the December 2026 build the ids of 1.2 billion edges were the string
    // store: 155 GB of a 180 GB file (issue 96). Nothing is lost by it: a
    // store holds one subgraph, and the API takes an edge id either way.
    edges_writer.write_all(":START_ID,:TYPE,:END_ID,edge_id:string,grebi:datasources:string[],grebi:subgraph:string,grebi:fromSourceIds:string[]".as_bytes()).unwrap();
    for prop in &all_edge_props {
        edges_writer.write_all(b",\"").unwrap();
        edges_writer.write_all(prop.as_bytes()).unwrap();
        edges_writer.write_all(b":string[]\"").unwrap();
    }
    edges_writer.write_all("\n".as_bytes()).unwrap();


    id_edges_writer.write_all(":START_ID,:TYPE,:END_ID\n".as_bytes()).unwrap();


    let mut n_nodes:i64 = 0;

    loop {
        let mut line: Vec<u8> = Vec::new();
        nodes_reader.read_until(b'\n', &mut line).unwrap();

        if line.len() == 0 {
            break;
        }
        if line[line.len() - 1] == b'\n' {
            line.pop();
        }

        let sliced = SlicedEntity::from_json(&line);

        write_node(&sliced, &all_entity_props, &mut nodes_writer, &add_prefix);

        for source_id in sliced.source_ids.iter() {
            write_id_row(&mut id_edges_writer, &sliced.id, &source_id, &add_prefix);
        }

        n_nodes = n_nodes + 1;
        if n_nodes % 1000000 == 0 {
            eprintln!("... written {} nodes", n_nodes);
        }
    }

    let mut n_edges:i64 = 0;

    loop {
        let mut line: Vec<u8> = Vec::new();
        edges_reader.read_until(b'\n', &mut line).unwrap();

        if line.len() == 0 {
            break;
        }
        if line[line.len() - 1] == b'\n' {
            line.pop();
        }

        let sliced = SlicedEdge::from_json(&line);

        write_edge(sliced, &all_edge_props, &mut edges_writer, &add_prefix);

        n_edges = n_edges + 1;
        if n_edges % 1000000 == 0 {
            eprintln!("... written {} edges", n_edges);
        }
    }

    nodes_writer.flush().unwrap();
    edges_writer.flush().unwrap();

    nodes_file.sync_all().unwrap();
    edges_file.sync_all().unwrap();

    eprintln!("prepare_db_import took {} seconds", start_time.elapsed().as_secs());

    Ok(())
}

fn write_node(entity:&SlicedEntity, all_node_props:&BTreeSet<String>, nodes_writer:&mut BufWriter<&File>, add_prefix:&[u8]) {

    let refs:Map<String,Value> = serde_json::from_slice(entity._refs.unwrap()).unwrap();

    // grebi:nodeId
    nodes_writer.write_all(b"\"").unwrap();
    nodes_writer.write_all(&add_prefix).unwrap();
    write_escaped_value(entity.id, nodes_writer);
    nodes_writer.write_all(b"\",\"").unwrap();

    // :LABEL
    nodes_writer.write_all(b"GraphNode").unwrap();
    entity.props.iter().for_each(|prop| {
        if prop.key == "grebi:type".as_bytes() {
            for val in &prop.values {
                nodes_writer.write_all(&[(31 as u8)]).unwrap();
                nodes_writer.write_all(&get_value_to_write(val.value, &refs)).unwrap();
            }
        }
    });

    nodes_writer.write_all(b"\",\"").unwrap();

    // grebi:datasources
    let mut is_first = true;
    entity.datasources.iter().for_each(|ds| {
        if is_first {
            is_first = false;
        } else {
            nodes_writer.write_all(&[(31 as u8)]).unwrap();
        }
        nodes_writer.write_all(ds).unwrap();
    });

    // grebi:subgraph
    nodes_writer.write_all(b"\",\"").unwrap();
    nodes_writer.write_all(entity.subgraph).unwrap();
    nodes_writer.write_all(b"\",").unwrap();

    // grebi:displayType
    nodes_writer.write_all(b"\"").unwrap();
    if entity.display_type.is_some() {
        write_escaped_value(entity.display_type.unwrap(), nodes_writer);
    }
    nodes_writer.write_all(b"\"").unwrap();

    // grebi:curie (compact CURIE derived in the link stage)
    nodes_writer.write_all(b",\"").unwrap();
    if entity.curie.is_some() {
        write_escaped_value(entity.curie.unwrap(), nodes_writer);
    }
    nodes_writer.write_all(b"\"").unwrap();

    for header_prop in all_node_props {
        if header_prop.starts_with("embedding:") {
            // these are written at the end
            continue;
        }
        nodes_writer.write_all(b",").unwrap();
        let mut wrote_any = false;
        for row_prop in entity.props.iter() {
            if row_prop.key == "grebi:nodeId".as_bytes() {
                continue; // already put in first column
            }
            if row_prop.key == "grebi:type".as_bytes() {
                continue; // already put in :LABEL column
            }
            if row_prop.key == "grebi:displayType".as_bytes() {
                continue; // already written above
            }
            if header_prop.as_bytes() == row_prop.key {
                let mut written_values:BTreeSet<Vec<u8>> = BTreeSet::new();
                for val in row_prop.values.iter() {
                    // Neo4j properties are flat, so a reified value is written
                    // as its bare value. Translations are left out: the
                    // property keeps the graph's language, which is what the
                    // Cypher templates and the tables built from them read.
                    let reified = if val.kind == JsonTokenType::StartObject { SlicedReified::from_json(&val.value) } else { None };
                    if reified.as_ref().map_or(false, |r| r.is_translated()) {
                        continue;
                    }
                    if !wrote_any {
                        nodes_writer.write_all(b"\"").unwrap();
                        wrote_any = true;
                    } else {
                        nodes_writer.write_all(&[(31 as u8)]).unwrap();
                    }
                    if let Some(reified) = reified {
                        let to_write = get_value_to_write(reified.value, &refs);
                        if !written_values.contains(&to_write) {
                            nodes_writer.write_all(&to_write).unwrap();
                            written_values.insert(to_write);
                        }
                        continue;
                    }
                    let to_write = get_value_to_write(val.value, &refs);
                    if !written_values.contains(&to_write) {
                        nodes_writer.write_all(&to_write).unwrap();
                        written_values.insert(to_write);
                    }
                }
                continue;
            }
        }
        if wrote_any {
            nodes_writer.write_all(b"\"").unwrap();
        }
    }

    // Embedding vectors:
    // Embeddings are now stored in PostgreSQL with pgvector, not in Neo4j.

    nodes_writer.write_all(b"\n").unwrap();

}

fn write_edge(edge:SlicedEdge, all_edge_props:&BTreeSet<String>, edges_writer: &mut BufWriter<&File>, add_prefix:&[u8]) {

    let refs:Map<String,Value> = serde_json::from_slice(edge._refs.unwrap()).unwrap();

    edges_writer.write_all(b"\"").unwrap();
    write_escaped_value(&add_prefix, edges_writer);
    write_escaped_value(edge.from_node_id, edges_writer); // START_ID
    edges_writer.write_all(b"\",\"").unwrap();
    write_escaped_value(edge.edge_type, edges_writer); // TYPE
    edges_writer.write_all(b"\",\"").unwrap();
    write_escaped_value(&add_prefix, edges_writer);
    write_escaped_value(edge.to_node_id, edges_writer); // END_ID
    edges_writer.write_all(b"\",\"").unwrap();
    write_escaped_value(edge.edge_id, edges_writer); // edge_id, bare: see the header
    edges_writer.write_all(b"\",\"").unwrap();

    // grebi:datasources
    let mut is_first_ds = true;
    edge.datasources.iter().for_each(|ds| {
        if is_first_ds {
            is_first_ds = false;
        } else {
            edges_writer.write_all(&[(31 as u8)]).unwrap();
        }
        edges_writer.write_all(ds).unwrap();
    });

    // grebi:subgraph
    edges_writer.write_all(b"\",\"").unwrap();
    edges_writer.write_all(edge.subgraph).unwrap();
    edges_writer.write_all(b"\"").unwrap();

    // grebi:fromSourceIds
    edges_writer.write_all(b",\"").unwrap();
    let mut is_first_sid = true;
    edge.from_source_ids.iter().for_each(|sid| {
        if is_first_sid {
            is_first_sid = false;
        } else {
            edges_writer.write_all(&[(31 as u8)]).unwrap();
        }
        edges_writer.write_all(
            &get_escaped_value(sid)
        ).unwrap();
    });
    edges_writer.write_all(b"\"").unwrap();

    for header_prop in all_edge_props {
        edges_writer.write_all(b",").unwrap();
        edges_writer.write_all(b"\"").unwrap();
        let mut is_first = true;
        for row_prop in &edge.props {
            for val in row_prop.values.iter() {
                if header_prop.as_bytes() == row_prop.key {
                    // as for nodes, translations stay out of Neo4j
                    if val.kind == JsonTokenType::StartObject && SlicedReified::from_json(&val.value).map_or(false, |r| r.is_translated()) {
                        continue;
                    }
                    if is_first {
                        is_first = false;
                    } else {
                        edges_writer.write_all(&[(31 as u8)]).unwrap();
                    }
                    edges_writer.write_all(&get_value_to_write(val.value, &refs)).unwrap();
                    break;
                }
            }
        }
        edges_writer.write_all(b"\"").unwrap();
    }

    edges_writer.write_all(b"\n").unwrap();
}

fn write_escaped_value(buf:&[u8], writer:&mut BufWriter<&File>) {

    for byte in buf.iter() {
        match byte {
            b'\n' => writer.write_all(b"\\n").unwrap(),
            b'\r' => writer.write_all(b"\\r").unwrap(),
            b'\t' => writer.write_all(b"\\t").unwrap(),
            b'\\' => writer.write_all(b"\\\\").unwrap(),
            b'"' => writer.write_all(b"\"\"").unwrap(),
            b => writer.write_all(&[*b]).unwrap(),
        }
    }
}


fn get_value_to_write(buf:&[u8], refs:&Map<String,Value>) -> Vec<u8> {

    let mut json = JsonParser::parse(buf);

    match json.peek().kind {
        JsonTokenType::StartString => {
            let str = json.string();

            let metadata = refs.get(&String::from_utf8_lossy(str).to_string());
            if metadata.is_some() {

                // this value had metadata so it's some kind of ID
                // all of these will also have corresponding edges
                //
                // in Neo4j we write all the labels first, then all the source IDs
                // the grebi:nodeId (merged ID) is not currently written as it probably has
                // limited value in neo4j prop val searches
                //
                let metadata_u = metadata.unwrap();
                let mut to_write = Vec::new();
                let names = metadata_u.get("grebi:name");
                if names.is_some() {
                    for name in names.unwrap().as_array().unwrap() {
                        if name.is_string() {
                            if to_write.len() > 0 {
                                to_write.push(31);
                            }
                            to_write.extend(get_escaped_value(name.as_str().unwrap().as_bytes()));
                        }
                    }
                } 
                let source_ids = metadata_u.get("grebi:sourceIds");
                for sid in source_ids.unwrap().as_array().unwrap() {
                    if sid.is_string() {
                        if to_write.len() > 0 {
                            to_write.push(31);
                        }
                        to_write.extend(get_escaped_value(sid.as_str().unwrap().as_bytes()));
                    }
                }
                return to_write;
            } else {
                // no metadata, just a regular string
                return get_escaped_value(&str);
            }
        },
        _ => {
            get_escaped_value(&buf)
        }
    }
}

fn write_id_row(id_edges_writer:&mut BufWriter<&File>, grebi_node_id:&[u8], actual_id:&[u8], add_prefix:&[u8]) {

    id_edges_writer.write_all(b"\"").unwrap();
    write_escaped_value(&add_prefix, id_edges_writer);
    write_escaped_value(grebi_node_id, id_edges_writer);
    id_edges_writer.write_all(b"\",\"").unwrap();
    write_escaped_value(b"sourceId", id_edges_writer);
    id_edges_writer.write_all(b"\",\"").unwrap();
    write_escaped_value(actual_id, id_edges_writer);
    id_edges_writer.write_all(b"\"\n").unwrap();
}


fn get_escaped_value(buf:&[u8]) -> Vec<u8> {
    return buf.iter().flat_map(|byte| {
        match byte {
            b'\n' => b"\\n".to_vec(),
            b'\r' => b"\\r".to_vec(),
            b'\t' => b"\\t".to_vec(),
            b'\\' => b"\\\\".to_vec(),
            b'"' => b"\"\"".to_vec(),
            b => vec![*b],
        }
    }).collect();
}
