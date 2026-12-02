"""Manage a single isolated Google Drive benchmark folder."""
import json
import re
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
import uuid

TOKEN_URL = "https://oauth2.googleapis.com/token"
FILES_URL = "https://www.googleapis.com/drive/v3/files"
FOLDER_TYPE = "application/vnd.google-apps.folder"
ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{8,200}\Z")


class ExperimentError(Exception):
    """A controlled error message that never embeds provider response content."""


class RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request_json(action, request):
    try:
        with build_opener(RejectRedirects()).open(request, timeout=20) as response:
            return json.load(response)
    except HTTPError as error:
        raise ExperimentError(f"{action}: HTTP {error.code}") from None
    except (OSError, ValueError):
        raise ExperimentError(f"{action}: transport or response decoding failure") from None


def load_private_settings(path):
    try:
        settings = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        raise ExperimentError("private XDrive configuration could not be read") from None
    parent = settings.get("remoteFolder", "") if isinstance(settings, dict) else ""
    fields = settings.get("secrets") if isinstance(settings, dict) else None
    if (not isinstance(parent, str) or not ID_PATTERN.fullmatch(parent)
            or not isinstance(fields, list) or len(fields) != 3
            or not all(isinstance(value, str) and value for value in fields)):
        raise ExperimentError("expected private XDrive folder ID and three OAuth settings")
    return parent, fields


class DriveRunFolder:
    def __init__(self, parent, credentials):
        self.parent = parent
        self.credentials = credentials
        self.name = "XDrive Live AB " + uuid.uuid4().hex
        self.folder_id = None

    def get_token(self):
        client_id, secret, refresh = self.credentials
        body = urlencode(
            {"client_id": client_id, "client_secret": secret, "refresh_token": refresh,
             "grant_type": "refresh_token"}
        ).encode()
        token = request_json("OAuth token exchange", Request(TOKEN_URL, data=body)).get("access_token")
        if not isinstance(token, str) or not token:
            raise ExperimentError("OAuth token response omitted the access token")
        return token

    def api(self, action, token, method="GET", suffix="", params=None, payload=None):
        url = FILES_URL + suffix
        if params:
            url += "?" + urlencode(params)
        headers = {"Authorization": "Bearer " + token}
        body = None
        if payload is not None:
            body = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json; charset=utf-8"
        return request_json(action, Request(url, method=method, headers=headers, data=body))

    def create(self):
        token = self.get_token()
        parent = self.api(
            "read dedicated benchmark parent", token, suffix="/" + self.parent,
            params={"fields": "id,name,mimeType,trashed,capabilities(canAddChildren)"},
        )
        if (parent.get("id") != self.parent or parent.get("trashed", False)
                or parent.get("mimeType") != FOLDER_TYPE
                or not parent.get("name", "").startswith("XDrive OAuth benchmark ")
                or not parent.get("capabilities", {}).get("canAddChildren")):
            raise ExperimentError("provided folder is not a writable dedicated XDrive OAuth benchmark parent")
        child = self.api(
            "create private run folder", token, "POST", params={"fields": "id,name,parents,mimeType,trashed"},
            payload={"name": self.name, "mimeType": FOLDER_TYPE, "parents": [self.parent]},
        )
        folder_id = child.get("id", "")
        if (not isinstance(folder_id, str) or not ID_PATTERN.fullmatch(folder_id)
                or folder_id == self.parent or child.get("name") != self.name
                or child.get("mimeType") != FOLDER_TYPE or child.get("parents") != [self.parent]
                or child.get("trashed", False)):
            raise ExperimentError("Drive did not verify the identity of the newly created run folder")
        self.folder_id = folder_id

    def cleanup(self):
        if self.folder_id is None:
            return {"state": "no_verified_run_folder"}
        token = self.get_token()
        suffix = "/" + self.folder_id
        verified = self.api(
            "verify owned folder before trash", token, suffix=suffix,
            params={"fields": "id,name,parents,mimeType,trashed"},
        )
        if (verified.get("id") != self.folder_id or verified.get("name") != self.name
                or verified.get("mimeType") != FOLDER_TYPE or verified.get("parents") != [self.parent]):
            return {"state": "owned_folder_verification_failed", "owned_scratch_name": self.name}
        if verified.get("trashed") is True:
            return {"state": "verified_trashed"}
        receipt = {"state": "cleanup_attempted"}
        try:
            listing = self.api(
                "verify remaining run files", token,
                params={"q": "'" + self.folder_id + "' in parents and trashed = false",
                        "fields": "nextPageToken,files(id)", "pageSize": 100},
            )
            receipt.update(visible_children=len(listing.get("files", [])),
                           child_count_is_lower_bound=bool(listing.get("nextPageToken")))
        except ExperimentError as error:
            receipt["listing_error"] = str(error)
        # Trash this verified child folder only. The parent and all other Drive objects stay untouched.
        self.api("trash owned run folder", token, "PATCH", suffix,
                 params={"fields": "id,trashed"}, payload={"trashed": True})
        confirmed = self.api("confirm run folder in trash", token, suffix=suffix, params={"fields": "id,trashed"})
        receipt["state"] = ("verified_trashed" if confirmed.get("id") == self.folder_id
                            and confirmed.get("trashed") is True else "trash_unconfirmed")
        if receipt["state"] != "verified_trashed":
            receipt["owned_scratch_name"] = self.name
        return receipt
