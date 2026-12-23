import type { Metadata } from "next";
import { Geist, Geist_Mono } from "next/font/google";
import "./globals.css";

const geistSans = Geist({
  variable: "--font-geist-sans",
  subsets: ["latin"],
});

const geistMono = Geist_Mono({
  variable: "--font-geist-mono",
  subsets: ["latin"],
});

export const metadata: Metadata = {
  title: "Kedon · Talk to your factory.",
  description:
    "Live autonomous multi-agent operating system for garment manufacturing — built on Go, Temporal, Policy/CaMeL guardrails, and PostgreSQL.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className={`${geistSans.variable} ${geistMono.variable}`}>
      <body className="bg-[#FAF9F7] text-[#0E0E10] font-[family-name:var(--font-geist-sans)] antialiased selection:bg-[#E6E8F5] selection:text-[#001399]">
        {children}
      </body>
    </html>
  );
}
