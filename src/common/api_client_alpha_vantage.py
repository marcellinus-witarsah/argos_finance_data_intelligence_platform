# API: Purpose to return a response
import requests

from common.logger import logger


class APIClientAlphaVantage:
    def __init__(self, session: requests.Session):
        if not session:
            raise ValueError("session is required.")
        self.session = session

    def fetch_cryptocurrency(self, url: str, query_params: dict, headers: dict) -> dict:
        logger.info(f"Extracting data via API from {url}.")
        response = self.session.get(
            url=url,
            params=query_params,
            headers=headers,
        )
        response.raise_for_status()
        logger.info("Extracted data via API successfull.")
        return response
