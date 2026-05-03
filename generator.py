def get_numbers():
    yield 1
    yield 2
    yield 3
    yield 4
    yield 5


# gen = get_numbers()
# for i in gen:
#     print(i)

def stateful():
    x = 0
    while True:
        x += 1
        yield x   

def chain(a, b):
    yield from a    # exhaust a first
    yield from b    # then exhaust b

# print(list(chain([1,2], [3,4])))  # [1, 2, 3, 4]

def fibonacci():
    a,b = 0, 1
    while True:
        yield a
        a,b = b,a+b
gen = fibonacci()
# print([next(gen) for _ in range(10)])


def accumulator():
    total = 0
    while True:
        total += yield total
    # value = yield total   # yield sends total out, receives next value into `value`
    # total += value

gen = accumulator()
print(gen)
print(next(gen)) # Primes the generator - runs until the first yield 
print(gen)
print(gen.send(20))
print(gen)
print(gen.send(30))
print(gen.send(5))
