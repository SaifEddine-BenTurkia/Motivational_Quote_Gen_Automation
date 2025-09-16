import gspread
from oauth2client.service_account import ServiceAccountCredentials

def test_google_sheets():
    creds_path = r"C:\Users\pc\Desktop\fun projects\Motivational_quote_gen\google-creds.json"
    scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
    creds = ServiceAccountCredentials.from_json_keyfile_name(creds_path, scope)
    client = gspread.authorize(creds)
    
    # List all accessible spreadsheets
    print("Accessible spreadsheets:")
    for sheet in client.openall():
        print(f"- {sheet.title}")
    
    # Try to access your specific sheet
    try:
        sheet = client.open("Motivational quotes").sheet1
        print(f"\nSheet found! Current data:")
        print(sheet.get_all_values())
    except Exception as e:
        print(f"Error accessing sheet: {e}")

if __name__ == "__main__":
    test_google_sheets()