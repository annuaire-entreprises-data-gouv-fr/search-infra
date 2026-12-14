import filecmp
import gzip
import json
import logging
import os
import re
from ast import literal_eval
from datetime import UTC, date, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Literal
from unicodedata import category, normalize
from urllib.parse import urlparse

import pandas as pd
import requests

from data_pipelines_annuaire.config import AIRFLOW_ENV
from data_pipelines_annuaire.helpers.datagouv import fetch_last_modified_date

logger = logging.getLogger(__name__)


def check_if_prod():
    return AIRFLOW_ENV == "prod"


def str_to_list(string):
    if string is None:
        return None
    try:
        li = literal_eval(string)
        return li
    except ValueError, SyntaxError, TypeError:
        logger.warning(f"***** str_to_list: Could not evaluate: {string!r}")
        return None


def str_to_bool(string):
    if string is None:
        return None
    if string == "true":
        return True
    elif string == "false":
        return False


def sqlite_str_to_bool(string):
    """Return True only if sqlite value is one, else (None or False) return None
    SQlite tables (egapro, entrepreneur spectacle, qualiopi) only include siren
    numbers which have those labels otherwise it's empty hence this function to make
    sure it gets labeled False"""
    return string == 1


def unique_list(lst):
    ulist = []
    [ulist.append(x) for x in lst if x not in ulist]
    return ulist


def unique_string(a):
    return " ".join(unique_list(a.strip().split(","))).strip()


def get_empty_string_if_none(string):
    if string is None:
        return ""
    return string


def dict_from_row(row):
    return dict(zip(row.keys(), row))


def normalize_string(string):
    if string is None:
        return None
    norm_string = (
        normalize("NFD", string.lower().strip())
        .encode("ascii", errors="ignore")
        .decode()
    )
    return norm_string


def normalize_date(date_string):
    if date_string is None or date_string == "":
        return

    date_patterns = ["%d-%m-%Y", "%Y-%m-%d", "%Y%m%d", "%d/%m/%Y"]
    for pattern in date_patterns:
        try:
            return (
                datetime.strptime(date_string, pattern)
                .replace(tzinfo=UTC)
                .strftime("%Y-%m-%d")
            )
        except ValueError:
            pass

    logger.debug(f"Date is not in expected format: {date_string}")


def parse_to_date(value: str | date | datetime | None) -> date | None:
    """
    Parse a value into a `date`.

    Accepts:
    - `date` / `datetime`
    - ISO strings like `YYYY-MM-DD` (and also `YYYY-MM-DDTHH:MM:SS...`, we take the date part)
    """
    if value is None:
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def add_years(d: date, years: int) -> date:
    """
    Add `years` to `d` preserving month/day when possible.

    If `d` is Feb 29 and the target year isn't leap, clamp to Feb 28.
    """
    try:
        return d.replace(year=d.year + years)
    except ValueError:
        return d.replace(year=d.year + years, day=28)


def compare_versions_file(
    original_file: str,
    new_file: str,
):
    should_continue = not filecmp.cmp(original_file, new_file)
    return should_continue


def check_if_monday():
    return datetime.now(tz=UTC).date().weekday() == 0


def get_last_lines(file_path: str, count: int = 1) -> list[bytes]:
    """
    Retrieve the last lines from a given file.

    Parameters:
    - file_path (str): The path to the file.
    - count (int): The number of lines to retrieve.

    Returns:
    - list[bytes]: The last lines.
    """
    try:
        with open(file_path, "rb") as f:
            try:  # catch OSError in case of a file shorter than `count` lines
                f.seek(-2, os.SEEK_END)
                newlines_found = 0
                while newlines_found < count:
                    if f.read(1) == b"\n":
                        newlines_found += 1
                    f.seek(-2, os.SEEK_CUR)
            except OSError as error:
                logger.error(f"{error}")
                f.seek(0)
            last_lines = f.readlines()[-count:]
            logger.info(f"Last lines: {last_lines}")

        return last_lines
    except Exception as e:
        logger.error(f"Error while reading last lines: {e}")
        return []


def convert_date_format(original_date_string):
    try:
        if original_date_string is None:
            return None
        # Convert to datetime object
        original_datetime = datetime.strptime(
            original_date_string, "%Y-%m-%d %H:%M:%S%z"
        )

        # Format
        converted_date_string = original_datetime.strftime("%Y-%m-%dT%H:%M:%S")

        return converted_date_string
    except Exception as e:
        # Handle invalid date string
        logger.error(f"Error: {e}")
        return None


def get_current_year():
    return datetime.now(tz=UTC).year


def get_fiscal_year(date):
    # Get the fiscal year based on the month of the date
    return date.year if date.month >= 7 else date.year - 1


def get_previous_months(
    lookback: int = 12,
    starting_date: date | None = None,
    string_format: bool = True,
    period_type: Literal["year", "month", "day"] = "month",
    step: int = 1,
) -> list[str] | list[date]:
    """
    Generate a list of continuous periods (months, years, weeks, or days)
    starting from a given date.

    Args:
        lookback (int): The number of previous periods to include in the list.
        starting_date (date): The starting date from which to calculate the previous periods.
        string_format (bool): If True outputs a list of string, otherwise dates. Default to True.
        period_type (Literal["year", "month", "day"]): The type of period to calculate.
            Defaults to "month".
        step (int): Step between each period. Default is 1.

    Returns:
        list[str | date]: A descending ordered list of strings or date of the previous periods.
    """
    if starting_date is None:
        starting_date = datetime.now(tz=UTC).date()

    _formats = {
        "year": "%Y",
        "month": "%Y-%m",
        "day": "%Y-%m-%d",
    }
    _time_delta = {
        "year": ({"day": 1, "month": 1}, {"days": 1}),
        "month": ({"day": 1}, {"days": 1}),
        "day": ({"hour": 0}, {"hours": 1}),
    }

    periods = [starting_date]

    for _ in range(lookback * step):
        period = periods[-1].replace(**_time_delta[period_type][0]) - timedelta(
            **_time_delta[period_type][1]
        )
        periods.append(period)

    if string_format:
        return [
            period.strftime(_formats[period_type])
            for i, period in enumerate(periods)
            if i % step == 0
        ]

    return periods


def remove_spaces(string):
    if string is None:
        return None
    return string.replace(" ", "")


def flatten_dict(dd, separator="_", prefix=""):
    return (
        {
            prefix + separator + k if prefix else k: v
            for kk, vv in dd.items()
            for k, v in flatten_dict(vv, separator, kk).items()
        }
        if isinstance(dd, dict)
        else {prefix: dd}
    )


def zip_file(file_path: str, chunk_size: int = 100000):
    zip_path = f"{file_path}.gz"
    with open(file_path, "rb") as orig_file, gzip.open(zip_path, "wb") as zipped_file:
        while True:
            chunk = orig_file.read(chunk_size)
            if not chunk:
                break
            zipped_file.write(chunk)
    return zip_path


def save_data_to_zipped_csv(df: pd.DataFrame, folder: str, filename: str):
    """Save DataFrame to CSV and log the action."""
    file_path: str = os.path.join(folder, filename)
    df.to_csv(file_path, index=False)
    zip_file(file_path)
    logger.info(f"Saved {filename} with {df.shape[0]} records.")


def flatten_object(obj, prop):
    res = ""
    for item in obj:
        res += f",{item[prop]}"
    return res[1:]


def get_date_last_modified(response=None, url=None) -> str | None:
    """
    Fetches the Last-Modified date from either a response object or a URL.
    Returns it in ISO 8601 format using `parse_date_string`.

    Args:
        response (requests.Response, optional): The HTTP response object if
        already available.
        url (str, optional): The URL of the file if no response is available.

    Returns:
        str: The Last-Modified date in '%Y-%m-%dT%H:%M:%S' format,
             or 'No date available' if not found.
    """
    try:
        if response:
            # If we already have a response object, use its headers
            last_modified_raw = response.headers.get("Last-Modified", None)
        elif url:
            # Make a HEAD request to get the headers
            head_response = requests.head(url)
            head_response.raise_for_status()
            last_modified_raw = head_response.headers.get("Last-Modified", None)

            # If not found in HEAD response, fallback to GET
            if last_modified_raw is None:
                get_response = requests.get(url)
                get_response.raise_for_status()
                last_modified_raw = get_response.headers.get("Last-Modified", None)
        else:
            raise ValueError("Either a response or URL must be provided")

        # Use parse_date_string to convert the Last-Modified date to ISO 8601 format
        return parse_date_string(last_modified_raw) if last_modified_raw else None
    except requests.RequestException as e:
        logger.error(f"Error fetching last modified date: {e}")
        return "Error fetching date"
    except Exception as e:
        logger.error(f"Error parsing date: {e}")
        return "Error parsing date"


def parse_date_string(
    date_string: str | None,
    input_formats: str | list[str] | None = None,
    output_format: str = "%Y-%m-%d",
    default_value: str = "No date available",
) -> str:
    """
    Parse a date string from various formats and return it in a specified format.

    Args:
        date_string (Optional[str]): The date string to parse.
        input_formats (Union[str, list[str]]): Format(s) to parse the input string.
                                               Can be a single format string or
                                               a list of format strings.
        output_format (str): The desired output format.
        default_value (str): The value to return if parsing fails.

    Returns:
        str: The parsed and formatted date string, or
        the default value if parsing fails.

    Examples:
        >>> parse_date_string("Mon, 01 Jan 2024 12:00:00 GMT")
        '2024-01-01'
        >>> parse_date_string("2024-01-01")
        '2024-01-01'
        >>> parse_date_string(None)
        'No date available'
        >>> parse_date_string("2024-01-01 15:30:00", output_format="%Y-%m-%d")
        '2024-01-01'
    """
    if input_formats is None:
        input_formats = [
            "%a, %d %b %Y %H:%M:%S %Z",
            "%Y-%m-%d",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
        ]
    if not date_string:
        return default_value

    if isinstance(input_formats, str):
        input_formats = [input_formats]

    for date_format in input_formats:
        try:
            parsed_date = datetime.strptime(date_string, date_format).replace(
                tzinfo=UTC
            )
            return parsed_date.strftime(output_format)
        except ValueError:
            continue

    return default_value


def extract_date_from_filename(filename):
    # Use regex to find a date pattern in the filename
    match = re.search(r"(\d{4}-\d{2}-\d{2})", filename)

    if match:
        date_string = match.group(1)
        # Parse the date string into a datetime object
        return (
            datetime.strptime(date_string, "%Y-%m-%d")
            .replace(tzinfo=UTC)
            .date()
            .isoformat()
        )
    else:
        return None


def fetch_latest_file_from_folder(
    folder_path: str, extension: str | None = None
) -> Path | None:
    """
    Fetches the latest file from the specified folder.

    Parameters:
        folder_path (str): The path to the folder to search.
        extension (str, optional): File extension to filter by (e.g., '.csv').
                                   If None, all files are considered.

    Returns:
        Optional[Path]: The path of the latest file, or None if no files are found.
    """
    path = Path(folder_path)

    if not path.is_dir():
        raise ValueError(f"The path '{folder_path}' is not a valid directory.")

    # Get files matching the extension or all files if no extension is specified
    files = list(path.glob(f"*{extension}")) if extension else list(path.glob("*"))

    if not files:
        return None  # No files found

    # Return the latest file based on modification time
    latest_file = max(files, key=lambda f: f.stat().st_mtime)
    logger.info(f"********Latest file found in folder: {latest_file}")
    return latest_file


def save_to_metadata(metadata_file: str, key: str, value: str) -> None:
    """
    Saves a key-value pair in a metadata JSON file.

    Args:
        metadata_file (str): The path to the metadata JSON file.
        key (str): The key to store in the metadata.
        value (str): The value to associate with the key.

    Returns:
        None
    """
    # Ensure the metadata file exists
    if not os.path.exists(metadata_file):
        with open(metadata_file, "w") as f:
            json.dump({}, f)

    # Load existing metadata
    with open(metadata_file, "r") as f:
        metadata = json.load(f)

    # Update the metadata with the new key-value pair
    metadata[key] = value

    # Save the updated metadata back to the file
    with open(metadata_file, "w") as f:
        json.dump(metadata, f, indent=4)


def fetch_and_store_last_modified_metadata(resource_id: str, file_path: str) -> None:
    """
    Fetch 'last_modified' from resource and save the date to a metadata file.
    """
    try:
        # Define the metadata file path
        metadata_path = os.path.join(file_path, "metadata.json")

        # Save the 'last_modified' date to the metadata file
        save_to_metadata(
            metadata_path, "last_modified", fetch_last_modified_date(resource_id)
        )

        logger.info(f"Last modified date saved successfully to {metadata_path}")

    except Exception as e:
        raise RuntimeError(f"Failed to save last modified metadata: {e}")


def fetch_last_modified_date_from_json(url: str) -> datetime | None:
    """
    Fetch and parse the 'last_modified' date from a JSON response at the given URL.

    Args:
        url (str): The URL to fetch the JSON data from.

    Returns:
        Optional[datetime]: The parsed 'last_modified' date if present and valid,
                            or None if not found or in case of any error.

    Raises:
        ValueError: If the URL is empty or not a string.
    """
    if not isinstance(url, str) or not url.strip():
        raise ValueError("URL must be a non-empty string")

    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()

        last_modified = data.get("last_modified")
        if last_modified:
            return datetime.fromisoformat(last_modified)
        return None

    except requests.exceptions.RequestException as e:
        logger.warning(f"Error fetching data: {e}")
        return None
    except ValueError as e:
        logger.warning(f"Error parsing JSON or date: {e}")
        return None


def simplify_date(datetime_str: str) -> str:
    if datetime_str is None:
        return None
    return datetime_str.split("T")[0]


def download_file(download_url: str, destination_path: str) -> None:
    logger.info(f"Downloading file from {download_url}")

    response = requests.get(download_url, stream=True)
    response.raise_for_status()

    with open(destination_path, "wb") as file:
        file.writelines(response.iter_content(chunk_size=1024 * 1024))

    logger.info(f"..download successful! File located in {destination_path}.")


def get_dates_since_start_of_month(
    include_today: bool = True,
    ascending: bool = True,
) -> list[str]:
    """
    Get the dates since the beginning of the month until today.

    Returns:
        list[str]: List of dates with YYYY-MM-DD string format.
    """
    last_day_of_month = datetime.now(tz=UTC).date()
    if not include_today:
        if last_day_of_month.day == 1:
            return []
        last_day_of_month -= timedelta(days=1)

    # Get the first day of the current month
    first_day_of_month = last_day_of_month.replace(day=1)

    # Generate the list of dates
    dates: list[str] = []
    day = first_day_of_month
    while day <= last_day_of_month:
        dates.append(day.strftime("%Y-%m-%d"))
        day += timedelta(days=1)

    dates.sort(reverse=(not ascending))

    return dates


def load_file(file_name: str):

    labels_file_path = Path(__file__).parent / "labels"

    with open(labels_file_path / file_name) as json_file:
        file_decoded = json.load(json_file)
    return file_decoded


def fetch_hyperlink_from_page(
    url: str, search_text: str, match_on: Literal["text", "href"] = "text"
) -> str:
    """
    Fetches a URL from a web page that matches the given search text.

    Args:
        url (str): The URL of the web page to search.
        search_text (str): The text to search for within the web page's HTML content:
            either the exact content of a link or a substring of its href,
            depending on match_on.
        match_on (Literal["text", "href"]): Whether to match search_text against
            the link's content or its href. Defaults to "text".
    Returns:
        str: The full URL found in the web page that matches the search text.
    Raises:
        ValueError: If no URL matching the search text is found in the HTML content.
        requests.exceptions.RequestException: If there is an issue with the provided URL.
    """

    parsed_url = urlparse(url)
    base_url = f"{parsed_url.scheme}://{parsed_url.netloc}"

    response = requests.get(url)
    response.raise_for_status()
    html_content = response.text

    logger.info(f"Looking for the URL behind: {search_text}")
    if match_on == "href":
        pattern = r'<a\s+[^>]*href="([^"]*' + re.escape(search_text) + r'[^"]*)"'
    else:
        pattern = r'<a\s+[^>]*href="([^"]+)"[^>]*>' + re.escape(search_text) + r"</a>"
    match = re.search(pattern, html_content)

    if not match:
        raise ValueError(f"No URL found in the html source of: {url}")
    hyperlink = match.group(1)

    if parsed_url.netloc not in hyperlink:
        hyperlink = base_url + match.group(1)

    logger.info(f"Likely found the hyperlink: {hyperlink}")

    return hyperlink


def is_url_valid(url: str) -> bool:
    """
    Check if a URL is valid and working.

    Args:
        url (str): The URL to check.

    Returns:
        bool: True if the URL is ok, False otherwise.
    """
    try:
        response = requests.head(url)
        return response.ok
    except requests.RequestException as e:
        logger.warning(f"Error checking URL status: {e}")
        return False


def html_to_text(html_string):
    return re.sub(r"<[^>]+>", " ", html_string).strip()


def fetch_data_processed_from_huwise(huwise_url: str) -> str:
    """
    Fetch the 'data_processed' field from an Huwise dataset API.

    Derives the dataset metadata URL from an export URL by removing
    '/exports/...' and query parameters.

    Args:
        huwise_url: An Huwise export URL
            (e.g., https://example.com/api/.../datasets/my-dataset/exports/csv?...)

    Returns:
        The 'data_processed' ISO datetime string, or None if not found.
    """
    parsed = urlparse(huwise_url)
    path = parsed.path

    exports_index = path.find("/exports")
    if exports_index != -1:
        path = path[:exports_index] + "/"

    metadata_url = f"{parsed.scheme}://{parsed.netloc}{path}"

    response = requests.get(metadata_url, timeout=10)
    response.raise_for_status()
    data = response.json()
    return data["metas"]["default"]["metadata_processed"]


def parse_json_safe(json_str: str) -> dict | None:
    if pd.isna(json_str) or not json_str:
        return None
    try:
        return json.loads(json_str)
    except json.JSONDecodeError, TypeError:
        return None


def keep_only_numbers(input_string: str | None) -> str | None:
    """
    Remove all non-numeric characters from a string.
    """
    if input_string is None:
        return None
    return re.sub(r"[^\d]", "", input_string)


def sanitize_free_text_for_tabular_format(
    value: str | None, max_length: int = 10000
) -> tuple[str, bool]:
    """Clean a text written by a user in a form, to store it in Grist or
    publish it as a CSV.

    The text keeps its original layout (spaces, line breaks, tabs) but:
    1. hidden characters are removed, so what a reader sees is exactly what is
       stored
    2. double quotes are removed so we can quote the fields in the CSV
    3. a text that would by identified as a formula in a spreadsheet is turned
       into plain text by adding a simple quote in front
    4. the length is truncated above a max length

    Returns the cleaned text and whether it was truncated or not.

    Warning : the text must still be passed as a query parameter or a field value
    and escaped when displayed.
    """
    # Uniformise the text so any unicode character is always stored the same way
    # Makes search, comparison, and so on, easier
    text = normalize("NFC", value or "")

    # Tabs and line breaks are the only control characters ("Cc") we keep
    kept_control_characters = ("\t", "\n", "\r")

    hidden_categories = (
        "Cc",  # Control: ASCII/C1 control characters (NUL, ESC, DEL)
        "Cf",  # Format: invisible formatting (bidi overrides, zero-width)
        "Co",  # Private use: no standard meaning, rendered unpredictably
        "Cs",  # Surrogate: lone UTF-16 halves, invalid in UTF-8
        "Cn",  # Unassigned: code points with no character defined
    )
    text = "".join(
        char
        for char in text
        if char in kept_control_characters or category(char) not in hidden_categories
    )

    text = text.replace('"', "")

    if text.lstrip()[:1] in ("=", "+", "-", "@"):
        text = f"'{text}"

    return text[:max_length], len(text) > max_length


def normalize_nom_domaine(value: str | None) -> str | None:
    """
    Nettoie un champ texte en un nom de domaine valide en minuscules, ou None si celui ci n'est pas valide.

    - Trim les espaces et passe en minuscules
    - Rejette les adresses e-mail
    - Retire le schéma : `https://`, `http:/`, etc.
    - S'arrête à la première valeur `/`, `?` ou `#` pour ne garder que le domaine
    - Retire le port et les points au début ou à la fin
    - Retire le préfixe `www.`
    - Rejette ce qui n'est pas un hostname valide : labels alphanumériques
      (accents compris) séparés par des points, tirets seulement à l'intérieur,
      extension d'au moins 2 lettres, 253 caractères au plus
    - Rejette les extensions absentes de la liste de l'IANA
    """
    if not value:
        return None
    nom_domaine = value.strip().lower()
    if "@" in nom_domaine:
        return None
    nom_domaine = re.sub(r"^[a-z]+:/*", "", nom_domaine)
    nom_domaine = re.split(r"[/?#]", nom_domaine, maxsplit=1)[0]
    nom_domaine = re.sub(r":\d+$", "", nom_domaine).strip(".")
    nom_domaine = nom_domaine.removeprefix("www.")
    label = r"[^\W_](?:(?:[^\W_]|-){0,61}[^\W_])?"
    if len(nom_domaine) > 253 or not re.match(
        rf"^(?:{label}\.)+[^\W\d_]{{2,63}}$", nom_domaine
    ):
        return None
    # IANA writes the accented extensions in punycode. Like `XN--P1AI` for `рф`.
    try:
        extension = nom_domaine.rsplit(".", 1)[1].encode("idna").decode().upper()
    except UnicodeError:
        return None
    if extension not in get_iana_extensions():
        return None
    return nom_domaine


@cache
def get_iana_extensions() -> frozenset[str]:
    """
    Get every existing top-level domain from the official IANA list:
    https://data.iana.org/TLD/tlds-alpha-by-domain.txt
    """
    with open(Path(__file__).parent / "labels" / "iana_tlds.txt") as file:
        return frozenset(
            line for line in file.read().splitlines() if not line.startswith("#")
        )
