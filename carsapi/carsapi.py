from flask import Flask, jsonify
from flask_cors import CORS
import pandas as pd
import os

app = Flask(__name__)
CORS(app)

DATA_PATH = '/app/data/bmw_global_sales_2018_2025.csv'

def load_data():
    if os.path.exists(DATA_PATH):
        df = pd.read_csv(DATA_PATH)
        return df.to_dict('records')
    return []

@app.route('/cars', methods=['GET'])
def get_cars():
    data = load_data()
    return jsonify(data)

@app.route('/cars/<string:region>', methods=['GET'])
def get_cars_by_region(region):
    if os.path.exists(DATA_PATH):
        df = pd.read_csv(DATA_PATH)
        filtered = df[df['Region'] == region]
        return jsonify(filtered.to_dict('records'))
    return jsonify([])

@app.route('/health', methods=['GET'])
def health():
    return jsonify({'status': 'ok'})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8081)

