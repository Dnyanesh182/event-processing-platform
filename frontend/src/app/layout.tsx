import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "Event Analytics Platform",
  description: "Real-time event processing and analytics dashboard",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className="dark">
      <body className="bg-slate-950 text-slate-100 antialiased">
        {children}
      </body>
    </html>
  );
}
