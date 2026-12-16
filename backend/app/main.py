from app.api import create_app
from app.local import same_origin

app = create_app()
local_app = same_origin(app)
