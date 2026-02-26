import os
from twilio.rest import Client
from dotenv import load_dotenv

load_dotenv()
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID")
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN")
client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
try:
    call = client.calls("CAa84bb7c90f3fbf23a8e730e27625768f").fetch()
    print(f"Call Status: {call.status}")
    
    # Fetch notifications/errors for the call
    notifications = client.calls("CAa84bb7c90f3fbf23a8e730e27625768f").notifications.list()
    for n in notifications:
        print(f"Error Code: {n.error_code} - Link: {n.more_info}")
        print(f"Message Text: {n.message_text}")
except Exception as e:
    print(e)
