FROM python:3.9-slim

WORKDIR /app

RUN pip install -r requirements.txt

COPY carsapi.py /app/

EXPOSE 8081

CMD ["python", "carsapi.py"]



