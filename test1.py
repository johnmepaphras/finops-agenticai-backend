import asyncio
from analytics import get_pricing_analytics 

result = asyncio.run(get_pricing_analytics())
print(result)

