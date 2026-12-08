# Group 119 Credit Card Fraud Analysis

This repository contains the pipeline used for the Prefect managed deployment.
The pipeline reads the public ULB / Worldline dataset, checks and prepares the
data, calculates descriptive statistics and EDA, and saves charts and run logs.
Prefect Cloud receives measured statistics and charts as artifacts.

The CSV is fetched from Kaggle at runtime and verified by its recorded SHA-256.
The repository contains no dataset records or credentials. See
PREFECT_MANAGED_START.md for deployment and evidence steps, and
ORIGINALITY_AND_SOURCES.md for attribution. The full local application and report
are maintained in the group's submission project folder.

This is an academic analysis of historical labels. It does not block payments or
claim live fraud detection accuracy.
