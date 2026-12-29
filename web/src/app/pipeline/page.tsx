import type { Metadata } from "next";

import { PageHeader } from "@/components/page-header";
import { PipelineView } from "@/components/pipeline/pipeline-view";
import { StateNotice } from "@/components/state-notice";

export const metadata: Metadata = {
  title: "Pipeline",
  description:
    "Throughput, latency p50 and p99 with the part the pipeline owns, consumer lag, watermark delay per partition, checkpoints, late trades and collector counters of the Riptide streaming pipeline.",
};

export default function Page() {
  return (
    <>
      <PageHeader title="Pipeline" notice={<StateNotice />}>
        How much data moves, how long a trade takes to become a row that can be queried, and
        where each stage stands, as the gateway reports it.
      </PageHeader>
      <PipelineView />
    </>
  );
}
