import os
from twilio.rest import Client
from dotenv import load_dotenv

load_dotenv()

# Twilio Credentials
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID")
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN")
TWILIO_PHONE_NUMBER = os.getenv("TWILIO_PHONE_NUMBER")
SERVER_URL = os.getenv("SERVER_URL")

def make_call(to_number: str):
    """
    Initiate an outbound call and connect it to our WebSocket stream.
    """
    if not all([TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_PHONE_NUMBER, SERVER_URL]):
        print("Error: Missing credentials in .env file.")
        print("Please ensure TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_PHONE_NUMBER, and SERVER_URL are set.")
        return

    client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)

    # We use a TwiML hosted by our own FastAPI server to define what happens 
    # when the user picks up the phone.
    twiml_url = f"{SERVER_URL}/twiml"

    print(f"Initiating call to {to_number}...")
    try:
        call = client.calls.create(
            to=to_number,
            from_=TWILIO_PHONE_NUMBER,
            url=twiml_url
        )
        print(f"Call initiated. Call SID: {call.sid}")
    except Exception as e:
        print(f"Failed to initiate call: {e}")

if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python call.py <phone_number>")
        print("Example: python call.py +1234567890")
    else:
        phone_number = sys.argv[1]
        make_call(phone_number)
