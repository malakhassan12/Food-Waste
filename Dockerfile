
FROM apache/airflow:3.2.1

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==3.2.1" \
    nbconvert \
    ipykernel \
    pandas \
    seaborn \
    scikit-learn \
    numpy \
    matplotlib \
    requests \
    pdfplumber \
    inflect \
    pyspellchecker \
    rapidfuzz \
    "kafka-python>=2.0,<3.0" \
    sqlalchemy \
    python-dotenv \
    psycopg2-binary \
    openpyxl