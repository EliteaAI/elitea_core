#!/usr/bin/python3
# coding=utf-8

#   Copyright 2026 EPAM Systems
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

""" Methods: the fetch of a discovered agent, pipeline or toolkit for a model-chat run (#6748) """

from pylon.core.tools import web  # pylint: disable=E0611,E0401

from ..utils.capability_fetch import REQUEST_KEYS, fetch_capability
from ..utils.capability_rank import REQUEST_KEYS as RANK_REQUEST_KEYS, rank_capabilities
from ..utils.capability_ticket import OFFER_KWARG, held_capability_offer


class Method:  # pylint: disable=E1101,R0903,W0201
    """
        Method Resource

        self is pointing to current Module instance

        web.method decorator takes zero or one argument: method name
        Note: web.method decorator must be the last decorator (at top)
    """

    @web.method()
    def fetch_discovered_capability(self, **kwargs):
        """ Worker bus (``restricted_fetch_discovered_capability``): one discovered entity for the run's sender, or a
        fixed error code. Never raises; only the request keys are read from ``kwargs``. """
        return fetch_capability(self, **{key: kwargs.get(key) for key in REQUEST_KEYS})

    @web.method()
    def rank_discovered_capabilities(self, **kwargs):
        """ Worker bus (``restricted_rank_discovered_capabilities``): scores of the run's offered entities for its
        query vectors, or a fixed error code. Never raises; only the request keys are read from ``kwargs``. """
        return rank_capabilities(self, **{key: kwargs.get(key) for key in RANK_REQUEST_KEYS})

    @web.method()
    def reconcile_offer_kwargs(self, task_id):
        """ The dispatch kwarg that hands a parked parent's ranking offer to its reconcile; empty when it has none. """
        offer = held_capability_offer(self, task_id)
        return {OFFER_KWARG: offer} if offer else {}
