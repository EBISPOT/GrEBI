#!/bin/bash
#
# Publish a data release, or an update of its queries, to the FTP site.
#
# Each publication is a new dated folder. A file that is the same as in the
# folder published before (the same size and time) is a hard link to that one,
# not a copy: after an update of the queries only queries.tar.xz and the tables
# of the queries that changed are new, and the stores, which are most of a
# release, are shared with the folder of the dataload. `latest` is replaced by
# links to the new folder's files in the same way.
#
# Hard links, not symbolic ones: they are served whatever the FTP and HTTP
# servers make of symlinks, and a folder stays whole when another is deleted.

if [ "$SLURM_JOB_PARTITION" != "datamover" ] && [ -z "$GREBI_PUBLISH_ANYWHERE" ]; then
  echo "Must run on a datamover node"
  exit 1
fi

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <datarelease_path>"
  exit 1
fi

set -e

DATARELEASE_PATH=$1
VERSION=${GREBI_RELEASE_VERSION:-$(date +"%Y-%b-%d")}

"$(dirname "$(readlink -f "$0")")"/check_datarelease.sh $DATARELEASE_PATH

FTP_BASE=${GREBI_FTP_DIR:-/nfs/ftp/public/databases/spot/kg}
FTP_PATH=$FTP_BASE/$VERSION
LATEST_PATH=$FTP_BASE/latest

# What was published last: its files are linked to where they have not changed.
# (A folder of the same date is being republished: it is its own predecessor.)
PREVIOUS=""
if [ -d "$FTP_PATH" ]; then
  PREVIOUS=$FTP_PATH.previous
  rm -rf "$PREVIOUS"
  mv "$FTP_PATH" "$PREVIOUS"
elif [ -d "$LATEST_PATH" ]; then
  PREVIOUS=$LATEST_PATH
fi
LINK_DEST=${PREVIOUS:+--link-dest=$PREVIOUS}

echo "Publishing $DATARELEASE_PATH to $FTP_PATH${PREVIOUS:+ (unchanged files linked from $PREVIOUS)}"
mkdir -p $FTP_PATH

# -L: out/ holds links into the work directory; -t: times are kept, which is
# how the next publication knows a file is unchanged.
rsync -rtL $LINK_DEST \
  --include='*.tar.xz' --include='*_metadata.json' --include='BUILD' --exclude='*' \
  $DATARELEASE_PATH/ $FTP_PATH/

# What linking a query's results needs, for updating the queries of the release.
rsync -rtL $LINK_DEST --relative $DATARELEASE_PATH/./linking/*/entity_metadata.jsonl $DATARELEASE_PATH/./linking/*/groups.txt $FTP_PATH/

# The tables of each graph, as CSV and as Parquet, and the list of them.
# query_results/ also holds the rows they were made from, as JSON lines thirty
# times their size; those stay behind.
rsync -rtL $LINK_DEST --relative \
  $DATARELEASE_PATH/./query_results/*/*.csv.gz $DATARELEASE_PATH/./query_results/*/*.parquet $DATARELEASE_PATH/./query_results/*/queries.json \
  $FTP_PATH/

if [ "$PREVIOUS" = "$FTP_PATH.previous" ]; then
  rm -rf "$PREVIOUS"
fi

echo "Linking $LATEST_PATH to the files of $FTP_PATH"
rm -rf $LATEST_PATH.new
cp -al $FTP_PATH $LATEST_PATH.new
rm -rf $LATEST_PATH
mv $LATEST_PATH.new $LATEST_PATH
