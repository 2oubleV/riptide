"use client";

import { fmtAge, fmtDateTime, fmtInt, fmtTime } from "@/lib/format";

import { useDataAge, useStatus } from "./data-provider";
import { StatusMark } from "./status-mark";

/**
 * Says on the page itself, in words, what the provenance strip says in one line: whether
 * the figures below are live, stale or a recording. Nothing is shown while live.
 */
export function StateNotice() {
  const status = useStatus();
  const age = useDataAge();
  if (status.mode === "live" || status.mode === "connecting") return null;

  let title: string;
  let body: React.ReactNode;
  if (status.mode === "stale") {
    title = "Stale data";
    body = (
      <>
        The gateway answers, but{" "}
        {age === null
          ? "its store holds no trade"
          : "no trade has reached the store for " + fmtAge(age)}
        : the collector is stopped or the replay has ended. Everything below is the last data
        as stored, with its real timestamps. It will move again as soon as trades arrive.
      </>
    );
  } else if (status.nothingToShow || !status.session) {
    title = "Nothing to show";
    body = (
      <>
        {status.reason} This build also contains no recorded session. Start the pipeline (
        <code>make up</code>, then <code>make replay</code>), or record a session with{" "}
        <code>pnpm record-session</code> and build again.
      </>
    );
  } else {
    const session = status.session;
    title = "Recorded session, not a live feed";
    body = (
      <>
        {status.reason} What follows are real answers of the gateway, saved on{" "}
        {fmtDateTime(session.recorded_at)}: {session.source}. {fmtInt(session.trades)} trades,
        dated by that replay from {fmtTime(session.data_from, { seconds: false })} to{" "}
        {fmtTime(session.data_to, { seconds: false })} UTC. Nothing on this page is updating.
      </>
    );
  }
  return (
    <aside
      role="note"
      aria-label={title}
      className="mt-6 flex w-fit max-w-full gap-3 rounded-panel border border-axis px-4 py-3 xl:mt-0"
      data-notice={status.mode}
    >
      <span className="mt-[5px]">
        <StatusMark mode={status.nothingToShow ? "none" : status.mode} />
      </span>
      <p className="max-w-[58ch] text-body">
        <span className="font-semibold">{title}.</span> {body}
      </p>
    </aside>
  );
}
