import urllib.request
try:
    urllib.request.urlopen("http://localhost:8000/")
    print("Server is up")
except Exception as e:
    print(f"Error: {e}")
