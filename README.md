# Confluent Intelligence: Self-Healing IT


https://github.com/user-attachments/assets/44a9833c-cb96-472e-8362-e2ebcc6c6296


## Before the hackathon

You need [uv](https://docs.astral.sh/uv/getting-started/installation/) and the
[Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html). Then, from this repository:

```bash
# 1. Sign in and check you can see the workshop environment
confluent login
confluent env list

# 2. Mint your API keys and write your credential card (credentials.env)
uv run deploy

# 3. Check your setup
uv run validate-setup
```

Step 3 should print:

```json
{"status":"OK","details":"If you can read this you are ready for the hackathon"}
```

```bash
# 4. Check the frontend works too
uv run ops-wall --validate-setup
```
