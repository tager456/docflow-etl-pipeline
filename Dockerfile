FROM python:3.11-slim
WORKDIR /app
COPY docflow ./docflow
COPY tests ./tests
RUN python -m unittest discover -s tests
EXPOSE 8080
CMD ["python", "-m", "docflow.server"]
