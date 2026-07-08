import Combine
import Foundation
import Observation

// The Observation runtime retains a registered `onChange` callback until one of
// the tracked properties mutates. To make cancellation release the caller's
// read/onChange closures and the last delivered value immediately (matching
// Combine's AnyCancellable semantics), all captures live on a coordinator that
// the runtime callback references only weakly. The token strongly owns the
// coordinator, so `cancel()` or dropping the token frees every capture even
// while the observed value stays idle; the runtime's pending callback then
// no-ops against a nil weak reference.
@MainActor
private protocol ObservedValueCancellation: AnyObject {
    func cancelObservation()
}

@MainActor
private final class ObservedValueCoordinator<V: Equatable>: ObservedValueCancellation {
    private var read: (@MainActor () -> V)?
    private var onChange: (@MainActor (V) -> Void)?
    private var hasDelivered = false
    private var lastDelivered: V?

    init(
        read: @escaping @MainActor () -> V,
        onChange: @escaping @MainActor (V) -> Void
    ) {
        self.read = read
        self.onChange = onChange
    }

    func cancelObservation() {
        read = nil
        onChange = nil
        lastDelivered = nil
    }

    func arm(shouldDeliver: Bool) {
        guard let read else { return }
        let value = withObservationTracking {
            read()
        } onChange: { [weak self] in
            Task { @MainActor [weak self] in
                self?.arm(shouldDeliver: true)
            }
        }

        guard self.read != nil else { return }
        if shouldDeliver {
            deliver(value)
        }
    }

    private func deliver(_ value: V) {
        if hasDelivered, lastDelivered == value {
            return
        }
        hasDelivered = true
        lastDelivered = value
        onChange?(value)
    }
}

// Cancellation is a single main-actor release of the coordinator; deinit drops
// the same reference if the owner discards the token, which frees the captures
// and turns any pending runtime callback into a no-op.
final class ObservationToken: @unchecked Sendable {
    // Safe because cancel runs on the main actor and deinit only performs the
    // same terminal release once no other reference to the token remains.
    private nonisolated(unsafe) var coordinator: (any ObservedValueCancellation)?

    fileprivate init(coordinator: any ObservedValueCancellation) {
        self.coordinator = coordinator
    }

    @MainActor
    var isCancelled: Bool {
        coordinator == nil
    }

    @MainActor
    func cancel() {
        coordinator?.cancelObservation()
        coordinator = nil
    }

    deinit {
        coordinator = nil
    }
}

@MainActor
func observeTrackedValue<V: Equatable>(
    initial: Bool = true,
    _ read: @escaping @MainActor () -> V,
    onChange: @escaping @MainActor (V) -> Void
) -> ObservationToken {
    let coordinator = ObservedValueCoordinator(read: read, onChange: onChange)
    coordinator.arm(shouldDeliver: initial)
    return ObservationToken(coordinator: coordinator)
}

@MainActor
func observedValuesPublisher<V: Equatable>(
    _ read: @escaping @MainActor () -> V
) -> AnyPublisher<V, Never> {
    Deferred {
        let subject = CurrentValueSubject<V, Never>(read())
        var token: ObservationToken?
        token = observeTrackedValue(initial: false, read) { value in
            subject.send(value)
        }
        return subject
            .handleEvents(
                receiveCompletion: { _ in
                    token?.cancel()
                    token = nil
                },
                receiveCancel: {
                    token?.cancel()
                    token = nil
                }
            )
            .eraseToAnyPublisher()
    }
    .eraseToAnyPublisher()
}
