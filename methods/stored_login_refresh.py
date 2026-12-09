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

""" Methods: mid-run access token of a stored login (#7916) """

from pylon.core.tools import web  # pylint: disable=E0611,E0401


class Method:  # pylint: disable=E1101,R0903,W0201
    """ Method Resource """

    @web.method()
    def stored_login_access_token(self, **kwargs):
        """ Worker bus: a fresh access token of a stored login the run holds a grant for. Never raises; only the
        request keys are read. """
        from ..utils.stored_login_refresh import serve  # pylint: disable=C0415
        #
        return serve(self, kwargs)
