import footnote from "markdown-it-footnote";
import { defineConfig } from "vitepress";
import llmstxt from "vitepress-plugin-llms";

const repository = "https://github.com/scalar-labs/scalardb-analytics-connectors";

export default defineConfig({
	title: "ScalarDB Analytics Connectors",
	description:
		"Read data from your sources into any query engine, with the meaning each source declares about its data.",
	lang: "en-US",
	base: "/scalardb-analytics-connectors/",
	// How the site is written; not a page.
	srcExclude: ["WRITING.md"],
	cleanUrls: true,
	lastUpdated: true,
	markdown: {
		config(md) {
			md.use(footnote);
		},
	},
	vite: {
		plugins: [llmstxt({ domain: "https://scalar-labs.github.io" })],
	},
	themeConfig: {
		nav: [
			{ text: "Guide", link: "/guide/getting-started" },
			{ text: "Connectors", link: "/connectors" },
			{ text: "Architecture", link: "/architecture" },
		],
		// Groups are not nested: vitepress-plugin-llms drops the base from the
		// links of nested groups.
		sidebar: [
			{
				text: "Guide",
				items: [{ text: "Getting started", link: "/guide/getting-started" }],
			},
			{
				text: "Concepts",
				items: [
					{ text: "Analytics types", link: "/guide/analytics-types" },
					{ text: "Source metadata", link: "/guide/source-metadata" },
					{ text: "Pushdown", link: "/guide/pushdown" },
					{ text: "Glossary", link: "/guide/glossary" },
				],
			},
			{
				text: "Query engines",
				items: [
					{ text: "Using with DuckDB", link: "/guide/duckdb" },
					{ text: "Using with Spark", link: "/guide/spark" },
				],
			},
			{
				text: "Connectors",
				items: [
					{ text: "Overview", link: "/connectors" },
					{ text: "PostgreSQL", link: "/connectors/postgresql" },
					{ text: "MySQL", link: "/connectors/mysql" },
					{ text: "SQL Server", link: "/connectors/sqlserver" },
					{ text: "Oracle", link: "/connectors/oracle" },
					{ text: "Salesforce", link: "/connectors/salesforce" },
					{ text: "DynamoDB", link: "/connectors/dynamodb" },
				],
			},
			{
				text: "Architecture",
				items: [
					{ text: "Overview", link: "/architecture" },
					{ text: "How pushdown works", link: "/architecture/pushdown" },
					{ text: "Writing a connector", link: "/architecture/writing-a-connector" },
					{ text: "Writing an engine adapter", link: "/architecture/writing-an-adapter" },
				],
			},
			{ text: "Changelog", link: "/changelog" },
		],
		outline: [2, 3],
		search: { provider: "local" },
		editLink: { pattern: `${repository}/edit/main/site/:path` },
		socialLinks: [{ icon: "github", link: repository }],
	},
});
