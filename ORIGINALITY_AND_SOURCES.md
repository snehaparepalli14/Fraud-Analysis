# Originality and source record

## Starting material

- The group's ZIP: `AIMLCZG549_Assignment1_Code_and_Assets.zip`, supplied by the user.
- The group's report: `Group 119 Assignment I Report.pdf`, supplied by the user.
- Course requirements: `Assignment 1.pdf`, supplied by the user.

The previous application is preserved under `original-submission/`. The working application is a task-specific, AI-assisted revision of that starting implementation: modular preprocessing, run-artifact persistence, computed charts, API failure handling, provider metadata access, and an API-driven dashboard. It is not represented as independent work by a named student without that student's review and contribution.

## External data and references

1. ULB Machine Learning Group / Worldline: [Credit Card Fraud Detection](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud). Preserve the dataset publisher's license and citation requirements. Do not claim ownership of the data. The implementation records its SHA-256 so results can be tied to the exact CSV.
2. [FastAPI documentation](https://fastapi.tiangolo.com/): framework lifecycle, HTTP endpoints, dependency-based authentication, OpenAPI/Swagger.
3. [pandas documentation](https://pandas.pydata.org/docs/): descriptive statistics, null handling, categorical binning, and encoding.
4. [scikit-learn documentation](https://scikit-learn.org/stable/): StandardScaler and RandomForestClassifier. Standard library usage is attributed; no third-party tutorial application is included.
5. [APScheduler 3.x documentation](https://apscheduler.readthedocs.io/en/3.x/): local interval scheduler.
6. [Cloud Run scheduled services](https://cloud.google.com/run/docs/triggering/using-scheduler): OIDC-authenticated scheduled requests.
7. [Cloud Run built-in service GET API](https://cloud.google.com/run/docs/reference/rest/v2/projects.locations.services/get).
8. [Cloud Scheduler built-in job GET API](https://cloud.google.com/scheduler/docs/reference/rest/v1/projects.locations.jobs/get).
9. [Google Cloud Storage Python client](https://cloud.google.com/python/docs/reference/storage/latest).

## Claims that must remain accurate

- No cloud deployment, API success, or screenshot is considered completed until directly observed.
- Six generated EDA charts use computed values; there are no invented pipeline timings, request counts, or imputed-null totals.
- `Class` counts describe historical ground-truth labels, not newly detected fraud.
- The baseline CSV contains no nulls. Artificial missing-value fixtures belong only to labeled tests.
- Exploratory feature importance is not held-out predictive accuracy and does not establish causation.
- Record actual group contributions; do not copy the old 25% allocation unless it remains factually correct.
- Record AI assistance in the form required by your course. Every member should be able to explain the submitted code.

No tool can promise a zero plagiarism score. Traceable sources, original project-specific implementation, honest contribution statements, and review against institutional rules are the basis for an original submission.
