import sys, os
os.chdir("/Users/hauflerfamily/Downloads/ai-bubble")
sys.argv = [
    "fetch_sec_data.py",
    "--user-agent", "Artem Gaufler arnold.gaufler@gmail.com",
    "--out-dir", "./data",
]
exec(open("fetch_sec_data.py").read())
