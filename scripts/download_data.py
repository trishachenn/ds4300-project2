import os
import json
import zipfile
import requests
from pathlib import Path

data = Path("data")
data.mkdir(exist_ok=True)


# Function to download files
def download_file(url, filename):

    path = data / filename

    if path.exists():
        print(f"{filename} already downloaded")
        return

    print(f"Downloading {filename}...")

    temp = path.with_suffix(".part")

    with requests.get(
        url, stream=True, timeout=120
    ) as response:

        response.raise_for_status()

        with open(temp, "wb") as file:
            for chunk in response.iter_content(8192):
                file.write(chunk)

    temp.rename(path)

    print(f"Finished downloading {filename}")


# Dataset 1: World Development Indicators
if not (data / "WDICSV.csv").exists():

    download_file(
        "https://databank.worldbank.org/data/download/WDI_CSV.zip",
        "wdi.zip"
    )

    with zipfile.ZipFile(data / "wdi.zip") as file:
        file.extract("WDICSV.csv", data)

    print("World Bank CSV extracted")

else:
    print("WDICSV.csv already downloaded")


# Dataset 2: REST Countries
path = data / "countries.json"

if not path.exists():

    print("Downloading REST Countries...")

    api_key = os.getenv("REST_COUNTRIES_API_KEY")

    if not api_key:
        raise RuntimeError(
            "countries.json is missing. Download it from "
            "the shared dataset folder linked in README.md "
            "and place it in data/."
        )

    url = "https://api.restcountries.com/countries/v5"

    headers = {
        "Authorization": f"Bearer {api_key}"
    }

    countries = []
    offset = 0

    while True:

        response = requests.get(
            url,
            headers=headers,
            params={
                "limit": 100,
                "offset": offset
            },
            timeout=60
        )

        response.raise_for_status()

        result = response.json()["data"]
        objects = result["objects"]

        countries.extend(objects)

        if not result["meta"]["more"]:
            break

        if not objects:
            raise RuntimeError("Empty API page")

        offset += len(objects)

    temp = path.with_suffix(".part")

    with open(temp, "w") as file:
        json.dump(countries, file, indent=2)

    temp.rename(path)

    print(f"Downloaded {len(countries)} countries")

else:
    print("countries.json already downloaded")


# Dataset 3: Human Development Index
download_file(
    "https://ourworldindata.org/grapher/human-development-index.csv",
    "hdi.csv"
)

print("All three datasets are ready!")