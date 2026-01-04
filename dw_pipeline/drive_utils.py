from googleapiclient.discovery import build
from google.oauth2 import service_account
import io
from googleapiclient.http import MediaIoBaseDownload

SERVICE_ACCOUNT_FILE = "service_account.json"
SCOPES = ['https://www.googleapis.com/auth/drive.readonly']


def get_drive_service():
    creds = service_account.Credentials.from_service_account_file(
        SERVICE_ACCOUNT_FILE, scopes=SCOPES
    )
    return build("drive", "v3", credentials=creds)


def download_file(file_id, local_folder, file_name):
    """Download a file from Google Drive into a local folder."""
    service = get_drive_service()

    request = service.files().get_media(fileId=file_id)

    local_path = f"{local_folder}/{file_name}"
    fh = io.FileIO(local_path, "wb")

    downloader = MediaIoBaseDownload(fh, request)
    
    done = False
    while not done:
        status, done = downloader.next_chunk()

    print(f"Downloaded: {local_path}")
    return local_path


def list_files_in_folder(folder_id):
    """Return ONLY .csv, .xlsx, .xls files from the folder."""
    service = get_drive_service()
    
    # Remove mimeType filter — get ALL files
    results = service.files().list(
        q=f"'{folder_id}' in parents and trashed = false",
        fields="files(id, name, mimeType)"
    ).execute()

    files = []

    for f in results.get("files", []):
        name = f["name"].lower()
        
        # Accept CSV, XLSX, XLS
        if name.endswith(".csv") or name.endswith(".xlsx") or name.endswith(".xls"):
            files.append(f)

    return files
