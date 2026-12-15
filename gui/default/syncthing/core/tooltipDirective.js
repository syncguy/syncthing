angular.module('syncthing.core')
    .directive('tooltip', function () {
        return {
            restrict: 'A',
            link: function (scope, element, attributes) {
                $(element).tooltip();
            }
        };
    })
    .directive('rhProgressTip', function () {
        return {
            restrict: 'A',
            link: function (scope, element) {
                var wrapper = element[0];
                var bar = wrapper.querySelector('[role="progressbar"]');
                var visible = false;
                var listeners = [];
                scope.rhTip = false;

                function show(value) {
                    visible = value;
                    scope.$evalAsync(function () {
                        scope.rhTip = value;
                    });
                }
                function listen(target, name, handler) {
                    target.addEventListener(name, handler);
                    listeners.push(function () {
                        target.removeEventListener(name, handler);
                    });
                }
                // Touch pointers implicitly leave at the end of a tap. Do not
                // interpret that (or compatibility mouse events) as mouse hover.
                if (window.PointerEvent) {
                    listen(wrapper, 'pointerenter', function (event) {
                        if (event.pointerType === 'mouse') { show(true); }
                    });
                    listen(wrapper, 'pointerleave', function (event) {
                        if (event.pointerType === 'mouse') { show(false); }
                    });
                    listen(bar, 'pointerup', function (event) {
                        if (event.pointerType === 'touch' || event.pointerType === 'pen') { show(true); }
                    });
                } else {
                    listen(wrapper, 'mouseenter', function () { show(true); });
                    listen(wrapper, 'mouseleave', function () { show(false); });
                    listen(bar, 'touchend', function () { show(true); });
                }
                listen(bar, 'focus', function () { show(true); });
                listen(bar, 'blur', function () { show(false); });
                listen(bar, 'click', function () { show(true); });
                listen(bar, 'keydown', function (event) {
                    if ((event.key === 'Escape' || event.keyCode === 27) && visible) {
                        event.stopPropagation();
                        show(false);
                    }
                });
                scope.$on('$destroy', function () {
                    listeners.forEach(function (remove) { remove(); });
                });
            }
        };
    });
