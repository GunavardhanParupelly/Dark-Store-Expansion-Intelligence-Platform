AI-Powered Dark Store Expansion Intelligence Platform

Overview
This project is an AI-assisted location intelligence platform designed to help quick-commerce companies such as Blinkit, Zepto, and Swiggy Instamart identify the best locations for opening new dark stores.
The platform combines geospatial analytics, business intelligence, and AI-powered recommendations to evaluate expansion opportunities across Hyderabad using H3 hexagonal spatial indexing.
Instead of relying on manual analysis, the system continuously evaluates demand, coverage, competition, and network gaps to recommend high-potential locations and explain why they are valuable.

Business Problem
Opening a new dark store is expensive and strategic.
A poor location can result in:
Low customer demandOverlap with existing storesPoor delivery performanceUnnecessary operational costs
The challenge is:
How can we identify the next best store location while improving delivery coverage and minimizing competition with existing stores?

Solution
The platform divides Hyderabad into H3 hexagonal cells and evaluates each area using a set of business and geospatial metrics.
For every hexagon the system calculates:
Demand potentialPopulation densityExisting store coverageDistance to nearest storeLocal competitionCoverage gapsExpansion opportunity score
These metrics are combined into a ranked list of expansion opportunities.
The highest-ranked hexagons represent the strongest candidates for future dark store placement.

System Architecture
Stores + Population + Geospatial Data
                    ↓
          PySpark Feature Engine
                    ↓
        Demand & Coverage Metrics
                    ↓
              Ontology Layer
                    ↓
      Interactive Workshop Dashboard
                    ↓
         AI Expansion Advisor (AIP)
                    ↓
       Recommendation & Explanation

Data Layer
The analytical foundation of the platform is built around H3 hexagons.

Expansion Hexagons
Each hexagon contains intelligence used for decision-making:
H3 IndexExpansion ScoreExpansion RankDemand ScorePopulation DensityCoverage StatusCoverage GapNearest Store DistanceNeighbor Store CountConfidence ScoreDecision Reason

Dark Stores
Store locations include:
Store NameCompanyLatitude / LongitudeCity
Supported competitors: Blinkit, Zepto, Swiggy Instamart

Intelligence Layer
The platform evaluates expansion opportunities using several business signals.

Demand Analysis
Measures the potential customer demand within a hexagon using population and surrounding activity indicators.

Coverage Analysis
Identifies areas that are underserved or outside the effective delivery radius of existing stores.

Competition Analysis
Evaluates store concentration and nearby competitor presence.

Opportunity Scoring
Combines demand, coverage, and competition into a single expansion score used to rank locations.

Interactive Dashboard
The application is built in Palantir Workshop and provides a unified decision-support experience.

Map View
Interactive H3 hexagon map showing:
Expansion opportunitiesExisting dark storesCompetitor locationsCoverage gaps

Filters
Users can filter by:
CompanyExpansion ScoreDemand ScorePopulation DensityCoverage StatusDistance to Nearest Store

Opportunity Table
A ranked table displays the strongest expansion candidates and supports sorting, filtering, and export.

AI Expansion Advisor
The platform includes an AI-powered advisor built with Palantir AIP.
The advisor retrieves real hexagon and store data from the ontology and answers business questions such as:
Where should we open the next store?What are the top expansion opportunities?Which areas have high demand but low coverage?Why is a specific location ranked highly?How do selected locations compare?
The AI does not generate recommendations from assumptions.
Instead, it reasons over the actual metrics stored within the platform and produces explainable recommendations.

Advanced Spatial Analysis
A custom geospatial engine identifies truly empty hexagons using point-in-polygon analysis.
This allows the system to distinguish between:
Areas that have nearby storesAreas that physically contain storesAreas with no store presence at all
This provides a more accurate view of expansion whitespace than simple distance-based calculations.

Key Features

Expansion Opportunity Ranking
Prioritizes the most promising locations for new dark stores.

Competitor Intelligence
Visualizes Blinkit, Zepto, and Swiggy store networks.

Coverage Gap Detection
Highlights underserved areas with poor delivery reach.

AI-Powered Recommendations
Provides business explanations for recommended locations.

Interactive Geospatial Analysis
Supports map selection, filtering, comparison, and exploration.

Explainable Decision Making
Every recommendation is backed by measurable business metrics.


Final Outcome
The platform transforms raw geospatial and operational data into actionable expansion intelligence.
It enables quick-commerce operators to move from:
Where can we open a store?
to:
Where should we open a store,
why should we open it there,
and what business impact will it create?

