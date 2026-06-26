from fastapi import FastAPI
from pydantic import BaseModel

class RuleDefinition(BaseModel):
    priority: int
    condition: str
    action: str

app = FastAPI()

@app.get("/")
async def read_root():
    return {"message": "Hello World"}
