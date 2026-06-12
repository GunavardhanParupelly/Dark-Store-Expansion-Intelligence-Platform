# AI-Powered Dark Store Expansion Intelligence Platform

## 🎥 Demo Walkthrough
[**Click here to watch the Demo Walkthrough Video (with playback speed controls)**](https://drive.google.com/file/d/1fuLqG26w9EXY2-UEepyjCXEEVymDyqq8/view?usp=sharing)

[![Dashboard Screenshot](assets/Screenshot%202026-06-07%20185958.png)](https://drive.google.com/file/d/1fuLqG26w9EXY2-UEepyjCXEEVymDyqq8/view?usp=sharing)


## Overview
This project is an AI-assisted location intelligence platform designed to help quick-commerce companies such as Blinkit, Zepto, and Swiggy Instamart identify the best locations for opening new dark stores.

The platform combines geospatial analytics, business intelligence, and AI-powered recommendations to evaluate expansion opportunities across Hyderabad using H3 hexagonal spatial indexing. Instead of relying on manual analysis, the system continuously evaluates demand, coverage, competition, and network gaps to recommend high-potential locations and explain why they are valuable.

## Business Problem
Opening a new dark store is expensive and strategic. A poor location can result in:
- Low customer demand
- Overlap with existing stores
- Poor delivery performance
- Unnecessary operational costs

**The challenge is:** How can we identify the next best store location while improving delivery coverage and minimizing competition with existing stores?

## Solution
The platform divides Hyderabad into H3 hexagonal cells and evaluates each area using a set of business and geospatial metrics. For every hexagon, the system calculates:
- Demand potential
- Population density
- Existing store coverage
- Distance to nearest store
- Local competition
- Coverage gaps
- Expansion opportunity score

These metrics are combined into a ranked list of expansion opportunities. The highest-ranked hexagons represent the strongest candidates for future dark store placement.

## System Architecture

```text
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
```

## Key Features

- **Expansion Opportunity Ranking:** Prioritizes the most promising locations for new dark stores.
- **Competitor Intelligence:** Visualizes Blinkit, Zepto, and Swiggy store networks.
- **Coverage Gap Detection:** Highlights underserved areas with poor delivery reach.
- **AI-Powered Recommendations:** Provides business explanations for recommended locations.
- **Interactive Geospatial Analysis:** Supports map selection, filtering, comparison, and exploration.
- **Explainable Decision Making:** Every recommendation is backed by measurable business metrics.

## Final Outcome
The platform transforms raw geospatial and operational data into actionable expansion intelligence. It enables quick-commerce operators to move from:
*"Where can we open a store?"*
to:
*"Where should we open a store, why should we open it there, and what business impact will it create?"*

---

## Technical Setup Instructions

1. Clone the repository to your local machine.
2. Create a virtual environment and activate it:
   ```bash
   python -m venv venv
   source venv/Scripts/activate # On Windows
   ```
3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Running the Code
Place your source data in the `data/` folder and execute the central pipeline script inside the `src/` directory:
```powershell
python src/run_pipeline.py
```
Outputs will be automatically saved to `data/target_hyd_data_and_script_output`.

## Architecture Diagram
![Architecture Diagram](assets/architecture_121402.png)
