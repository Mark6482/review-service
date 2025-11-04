from datetime import datetime
from typing import Optional

class Review:
    def __init__(self, **kwargs):
        self.id = kwargs.get('_id')
        self.type = kwargs.get('type')
        self.rating = kwargs.get('rating')
        self.comment = kwargs.get('comment')
        self.user_id = kwargs.get('user_id')
        self.created_at = kwargs.get('created_at', datetime.utcnow())
        self.updated_at = kwargs.get('updated_at')

class RestaurantReview(Review):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.restaurant_id = kwargs.get('restaurant_id')
        self.type = "restaurant"

class CourierReview(Review):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.courier_id = kwargs.get('courier_id')
        self.order_id = kwargs.get('order_id')
        self.type = "courier"