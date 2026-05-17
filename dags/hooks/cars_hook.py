from airflow.hooks.base import BaseHook
import requests
import json

class CarsHook(BaseHook):
    """Хук для подключения к Cars API"""
    
    conn_name_attr = 'cars_conn_id'
    default_conn_name = 'cars_default'
    conn_type = 'http'
    hook_name = 'Cars API Hook'

    def __init__(self, conn_id='cars_api', *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.base_url = None
        self._get_connection()

    def _get_connection(self):
        """Получение URL из подключения Airflow"""
        conn = self.get_connection(self.conn_id)
        self.base_url = f"http://{conn.host}:{conn.port}"
        return self.base_url

    def get_all_cars(self):
        """Получение всех автомобилей"""
        if not self.base_url:
            self._get_connection()
        url = f"{self.base_url}/cars"
        response = requests.get(url)
        response.raise_for_status()
        return response.json()

    def get_cars_by_region(self, region):
        """Получение автомобилей по региону"""
        if not self.base_url:
            self._get_connection()
        url = f"{self.base_url}/cars/{region}"
        response = requests.get(url)
        response.raise_for_status()
        return response.json()


