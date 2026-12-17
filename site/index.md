---
layout: home

hero:
  name: ScalarDB Analytics Connectors
  text: Read data from your sources into any query engine, with its declared meaning
  tagline: Connect your query engine to your data sources, from PostgreSQL to Salesforce. The data arrives with what each source declares about it, ready for semantic catalogs and AI agents to understand and combine across sources.
  actions:
    - theme: brand
      text: Get started
      link: /guide/getting-started
    - theme: alt
      text: Connectors
      link: /connectors
    - theme: alt
      text: Architecture
      link: /architecture

features:
  - title: Source-declared semantics
    details: Each connector also returns what its source declares about each table, as a document with a published schema for semantic catalogs and AI agents. Compare it with a later read of the same table to see what changed at the source.
    link: /guide/source-metadata
    linkText: About source metadata
  - title: For the engine you run
    details: The same connectors serve whichever query engine you use. DuckDB is supported today, with one package per platform, and Spark support is in development.
    link: /guide/getting-started
    linkText: Get started with DuckDB
  - title: Open and extensible
    details: Apache-2.0 and built on open standards such as Apache Arrow. Add a connector for your own source, or support for another engine.
    link: /architecture
    linkText: Read the architecture
---
