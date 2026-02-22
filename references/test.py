import requests
import time
from proxy_manager import ProxyManager

def main():
    print("Initializing ProxyManager...")
    pm = ProxyManager()
    
    # Use verified proxies from DB for better success rate
    pm.load_proxies_from_db()
    
    # Get a proxy with a valid, logged-in session
    # This will automatically create an account if one doesn't exist for the proxy
    proxy_url, headers = pm.get_proxy_with_session()
    
    if not proxy_url or not headers:
        print("Failed to get a valid proxy with session.")
        return

    print(f"Successfully obtained session for proxy: {proxy_url}")
    # Masking token for display
    display_headers = headers.copy()
    if 'authorization' in display_headers:
        display_headers['authorization'] = display_headers['authorization'][:15] + "..."
    if 'x-website-token' in display_headers:
        display_headers['x-website-token'] = display_headers['x-website-token'][:5] + "..."
        
    print(f"Headers prepared: {display_headers}")

    params = {
        'page': '1',
        'pageSize': '1',
    }
    
    target_content_id = 'Vhxs8L' # From original test.py
    url = f'https://api.gofile.io/contents/{target_content_id}'

    print(f"Requesting {url}...")
    try:
        proxies = {'http': proxy_url, 'https': proxy_url}
        start_time = time.time()
        
        # Verify=False to allow proxy MITM if needed, though Gofile requires valid SSL.
        # But for test script, we can trust requests if proxy is verified.
        response = requests.get(url, params=params, headers=headers, proxies=proxies, timeout=10)
        elapsed = time.time() - start_time
        
        print(f"Response Status: {response.status_code} (took {elapsed:.2f}s)")
        
        if response.status_code == 200:
            try:
                data = response.json()
                print("Response Data:")
                print(data)
                pm.report_success(proxy_url)
            except Exception as e:
                print(f"Failed to parse JSON: {e}")
                pm.report_error(proxy_url)
        else:
            print(f"Request failed with status {response.status_code}")
            print(response.text)
            pm.report_error(proxy_url)
            
    except Exception as e:
        print(f"Request exception: {e}")
        pm.report_error(proxy_url)

if __name__ == "__main__":
    main()