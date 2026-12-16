// The fixture function returns the value it was given. It exists to prove that a real TypeScript
// toolchain builds inside the container sandbox.
export function identity<T>(value: T): T {
  return value;
}

console.log(JSON.stringify(identity({ runtime: "typescript" })));
