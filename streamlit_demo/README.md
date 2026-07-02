# Streamlit Cloud Demo

This is a Streamlit-friendly portfolio demo for the Industrial Timeseries Data Platform.

It has two modes:

- `Demo data`: runs entirely on Streamlit Cloud with generated sensor data.
- `Live API`: calls the local FastAPI service when the full Docker stack is running.

## Run locally

```bash
cd streamlit_demo
streamlit run streamlit_app.py
```

For live mode, start the platform first:

```bash
make up
```

Then set the sidebar mode to `Live API` and use:

```text
http://localhost:8000
```

## Deploy to Streamlit Cloud

1. Push this repository to GitHub.
2. Create a new Streamlit app.
3. Set the app path to:

```text
streamlit_demo/streamlit_app.py
```

4. Streamlit Cloud will install dependencies from:

```text
streamlit_demo/requirements.txt
```

Use `Demo data` mode for the public cloud demo. Streamlit Cloud cannot access your local Docker Compose network unless the FastAPI service is deployed publicly.
