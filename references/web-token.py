import requests

cookies = {
    'accountToken': 'LiYwZqndsVEEiIU3pqHRF6Xizjf8FJ11',
}

headers = {
    'accept': '*/*',
    'accept-language': 'ko-KR,ko;q=0.9',
    'cache-control': 'no-cache',
    'pragma': 'no-cache',
    'priority': 'u=1',
    'referer': 'https://gofile.io/',
    'sec-ch-ua': '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"macOS"',
    'sec-fetch-dest': 'script',
    'sec-fetch-mode': 'no-cors',
    'sec-fetch-site': 'same-origin',
    'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36',
    # 'cookie': 'accountToken=LiYwZqndsVEEiIU3pqHRF6Xizjf8FJ11',
}

response = requests.get('https://gofile.io/dist/js/config.js', cookies=cookies, headers=headers)

print(response.text)