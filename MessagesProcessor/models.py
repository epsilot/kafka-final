import faust


class Product(faust.Record):
    data: str


class ForbiddenProduct(faust.Record):
    name: str
    action: str

