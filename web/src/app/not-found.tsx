import type { Metadata } from "next";
import Link from "next/link";

import { PageHeader } from "@/components/page-header";

export const metadata: Metadata = {
  title: "Page not found",
  description: "This address does not match a page of the Riptide dashboard.",
};

export default function NotFound() {
  return (
    <>
      <PageHeader title="Page not found">
        This address does not match a page of the dashboard.
      </PageHeader>
      <p className="prose-line mt-6 text-body">
        The site has four pages: <Link href="/">Live market</Link>,{" "}
        <Link href="/spread">Cross exchange gap</Link>, <Link href="/pipeline">Pipeline</Link> and{" "}
        <Link href="/architecture">Architecture</Link>.
      </p>
    </>
  );
}
