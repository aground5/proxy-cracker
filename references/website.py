import requests

headers = {
    'accept': '*/*',
    'accept-language': 'ko-KR,ko;q=0.9',
    'authorization': 'Bearer LiYwZqndsVEEiIU3pqHRF6Xizjf8FJ11',
    'cache-control': 'no-cache',
    'origin': 'https://gofile.io',
    'pragma': 'no-cache',
    'priority': 'u=1, i',
    'referer': 'https://gofile.io/',
    'sec-ch-ua': '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"macOS"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'sec-fetch-site': 'same-site',
    'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36',
}

response = requests.get('https://api.gofile.io/accounts/website', headers=headers)

print(response.json())