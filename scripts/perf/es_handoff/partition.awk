BEGIN { OFS="\t"; print "kind","tid","cpu","micros","cycles","phase","compress","dict","fallback","preempt" }
function flush() {
  if (cycles>0) {
    phase=piece?"in-memory":merge?"merge":duplicate?"keys":scan?"scan":prep?"prepare":handler?"handler":compress?"compression":network?"http":"other"
    print "sample",tid,cpu,stamp,cycles,phase,compress,dict,fallback,0
  }
  cycles=merge=duplicate=scan=handler=compress=dict=fallback=piece=network=prep=0
}
/^[ ]*[0-9]+ +\[[0-9]+\]/ {
  flush()
  tid=$1
  cpu=substr($2,2,length($2)-2)+0
  stamp=sprintf("%.0f",$3*1000000)
  if ($4=="PERF_RECORD_SWITCH") {
    print $5,tid,cpu,stamp,0,"-",0,0,0,($6=="preempt"||/preempt/)?1:0
  } else {
    cycles=$4+0
  }
  next
}
cycles && /PhysicalMergeWork|::Merge::|::MergeWriter::|::MergePlan::|::RunningMerge::|::MergeUnitItem::|::MergeOrder::|::MergedPostings/ { merge=1 }
cycles && /::MergePiecesLocked|::MaintainPieces|::MergeWriter::FlushPiece/ { piece=1 }
cycles && /::Connection::Prepare\(|::PrepareCached[<(]|::PrepareInternal\(/ { prep=1 }
cycles && /::HttpSession::|::HttpSession>|::HttpServer::/ { network=1 }
cycles && /::FindDuplicate(In)?[<(]|::Writes::(CheckKeys|CatchUpKeys)\(/ { duplicate=1 }
cycles && /::EsBulkExecute\(/ { scan=1 }
cycles && /::BulkHandler::Handle\(/ { handler=1 }
cycles && /::ColumnWriter::Compress\(/ { compress=1 }
cycles && /::term_dict::/ { dict=1 }
cycles && /::EsBatch::Parse\(|::ApplyBatch\(|::ApplyGroupedBulk\(/ { fallback=1 }
END { flush() }
