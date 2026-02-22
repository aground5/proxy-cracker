import requests
import json
import time

def fetch_proxies():
    # GeoNode Free Proxy List API
    base_url = "https://proxylist.geonode.com/api/proxy-list"
    
    all_proxies = []
    
    print("Fetching proxies from GeoNode...")
    
    # Fetch 5 pages * 500 = 2500 potential proxies
    # Each page returns 'limit' items.
    for page in range(1, 6):
        try:
            params = {
                "limit": "500",
                "page": str(page),
                "sort_by": "lastChecked",
                "sort_type": "desc"
            }
            
            print(f"Requesting page {page}...")
            # Increased timeout just in case
            response = requests.get(base_url, params=params, timeout=30)
            
            if response.status_code == 200:
                data = response.json()
                data_list = data.get('data', [])
                print(f"Got {len(data_list)} proxies from page {page}")
                
                for item in data_list:
                    # GeoNode format example:
                    # {"ip": "51.210.249.202", "port": "29439", "protocols": ["socks4"], "country": "FR", ...}
                    
                    ip = item.get('ip')
                    port = item.get('port')
                    protocols = item.get('protocols', [])
                    country = item.get('country')
                    
                    if not ip or not port:
                        continue
                        
                    # Protocol Priority: socks5 > socks4 > https > http
                    protocol = 'http'
                    if 'socks5' in protocols:
                        protocol = 'socks5'
                    elif 'socks4' in protocols:
                        protocol = 'socks4'
                    elif 'https' in protocols:
                        protocol = 'https'
                    # Default to http if only http is present or empty
                    
                    proxy_obj = {
                        "ip": ip,
                        "port": port,
                        "protocol": protocol,
                        "country": country,
                        "alive": True # Assumed alive since we just fetched from "lastChecked"
                    }
                    all_proxies.append(proxy_obj)
            else:
                print(f"Failed to fetch page {page}: {response.status_code}")
                
            time.sleep(1) # Be nice to API
            
        except Exception as e:
            print(f"Error fetching page {page}: {e}")

    # Load existing proxies.txt to merge
    existing_proxies = []
    try:
        with open("proxies.txt", "r") as f:
            old_data = json.load(f)
            existing_proxies = old_data.get("proxies", [])
    except (FileNotFoundError, json.JSONDecodeError):
        pass

    # Merge (remove duplicates based on ip:port)
    seen = set()
    merged_list = []
    
    # Add new first (fresher)
    for p in all_proxies:
        key = f"{p['ip']}:{p['port']}"
        if key not in seen:
            seen.add(key)
            merged_list.append(p)
            
    # Add given old if not seen
    for p in existing_proxies:
        key = f"{p['ip']}:{p['port']}"
        if key not in seen:
            seen.add(key)
            merged_list.append(p)
            
    print(f"Total unique proxies after merge: {len(merged_list)}")
    
    # Save back to proxies.txt
    with open("proxies.txt", "w") as f:
        json.dump({"proxies": merged_list, "updated_at": time.time()}, f, indent=2)
        
    print("Saved to proxies.txt")

if __name__ == "__main__":
    fetch_proxies()
