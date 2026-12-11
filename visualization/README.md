# NYC Pawprint — Geospatial Analysis and Visualization

## Overview

This module visualizes the integrated analytical results of the NYC Canine Welfare Map project, identifying geographic gaps in public dog-run availability relative to recorded dog licensing activity.


## Technologies

- Python and Jupyter Notebook
- Pandas and NumPy
- GeoPandas and Shapely
- Matplotlib
- Folium
- Tableau
- GeoJSON

## Methodology

1. Load the aggregated Hive output from the project repository.
2. Download ZCTA boundaries from NYC Open Data.
3. Convert WKT geometries into spatial objects and validate geometry integrity.
4. Perform a validated one-to-one spatial-data join across 221 study ZCTAs.
5. Generate static and interactive maps of priority areas and dog-run availability.
6. Compare priority and non-priority areas using licensing, population, and 311 complaint metrics.
7. Export the integrated geographical dataset in GeoJSON format for Tableau visualization.

## Key Findings

- 221 study ZCTAs
- 96,019 recorded license periods
- 92 listed public dog runs
- 19 priority review areas
- 18.3% of recorded license periods concentrated in priority areas

## Tableau Dashboard

The dashboard presents three complementary geographical views:

- Priority review areas
- Dog licensing intensity per 1,000 residents
- Public dog-run availability per 1,000 recorded license periods

![NYC Pawprint Dashboard](NYC_Pawprint_Visualization.png)

## Reproducibility

Open `NYC_Pawprint_Visualization.ipynb` in Jupyter Notebook and execute the cells sequentially in a dedicated Python environment.

The notebook includes dependency installation, data retrieval, geometry validation, exploratory analysis, visualization, and GeoJSON export.

Internet access is required to retrieve the source datasets. Live source updates may affect reproduced results.

## Limitations

- Recorded license periods do not represent unique dogs.
- Residents may access facilities across ZCTA boundaries.
- Listed dog runs do not capture every available off-leash space.
- The analysis is descriptive rather than causal.

Visualization is performed on the aggregated analytical output following distributed Hadoop and Hive processing.
