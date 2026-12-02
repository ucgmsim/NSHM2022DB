"""Query the GNS Weka API and download its source files."""

from pathlib import Path
from typing import Any

import requests

API_URL = "https://nshm-api.gns.cri.nz/weka-app-api/graphql"

LOGIC_TREE_QUERY = """query ($version: String!) {
  get_model(version: $version) {
    source_logic_tree { branch_sets {
      short_name
      branches { tag weight sources {
        __typename
        ... on BranchInversionSource { inversion_id rupture_set_id }
        ... on BranchDistributedSource { nrml_id }
      } }
    } }
  }
}"""

FILE_QUERY = """query ($id: ID!) {
  node(id: $id) { ... on FileInterface { file_url } }
}"""


def graphql(api_key: str, query: str, **variables: str) -> dict[str, Any]:
    """Run a Weka GraphQL query.

    Parameters
    ----------
    api_key : str
        Weka API key.
    query : str
        GraphQL query.
    **variables : str
        Query variables.

    Returns
    -------
    dict[str, Any]
        The `data` of the response.

    Raises
    ------
    RuntimeError
        If the response has errors.
    """
    response = requests.post(
        API_URL,
        json={"query": query, "variables": variables},
        headers={"X-API-KEY": api_key},
        timeout=60,
    )
    response.raise_for_status()
    body = response.json()
    if body.get("errors"):
        raise RuntimeError(f"Weka API error: {body['errors']}")
    return body["data"]


def download(api_key: str, toshi_id: str, cache_dir: Path | None) -> bytes:
    """Download a Toshi file, or read it from the cache.

    Parameters
    ----------
    api_key : str
        Weka API key.
    toshi_id : str
        Toshi ID of the file.
    cache_dir : Path | None
        Directory to keep downloaded files in. No cache if None.

    Returns
    -------
    bytes
        The file content (a zip file).
    """
    cached = cache_dir / toshi_id.replace("/", "_") if cache_dir else None
    if cached and cached.exists():
        return cached.read_bytes()
    url = graphql(api_key, FILE_QUERY, id=toshi_id)["node"]["file_url"]
    response = requests.get(url, timeout=600)
    response.raise_for_status()
    if cached:
        cached.parent.mkdir(parents=True, exist_ok=True)
        cached.write_bytes(response.content)
    return response.content
