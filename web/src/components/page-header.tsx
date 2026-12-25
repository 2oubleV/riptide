import type { ReactNode } from "react";

/** Page title and the one sentence that says what the page shows and why it matters. */
export function PageHeader({ title, children }: { title: string; children: ReactNode }) {
  return (
    <header>
      <h1 className="text-title">{title}</h1>
      <p className="prose-line mt-3 text-lead text-ink">{children}</p>
    </header>
  );
}

export function Section({
  title,
  id,
  children,
  intro,
}: {
  title: string;
  id?: string;
  intro?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className="mt-14" id={id} aria-labelledby={id ? id + "-title" : undefined}>
      <h2 className="text-section" id={id ? id + "-title" : undefined}>
        {title}
      </h2>
      {intro ? <p className="prose-line mt-2 text-body text-ink-2">{intro}</p> : null}
      <div className="mt-5">{children}</div>
    </section>
  );
}
